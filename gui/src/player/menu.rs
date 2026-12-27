//! The menus, and the small windows that show them.

use std::path::{Path, PathBuf};

use gpui::{
    AnyWindowHandle, App, AppContext as _, AsyncApp, Bounds, Context, Pixels, Point, Role,
    ScrollHandle, SharedString, Size, Task, Toggled, WeakEntity, Window,
    WindowBackgroundAppearance, WindowBounds, WindowDecorations, WindowHandle, WindowKind,
    WindowOptions, div, point, popup, prelude::*, px, size,
};

use super::Player;
use super::controls::{Act, Menu, Page, Pane};
use super::list::Order;
use super::settings::{BarStyle, Picture, Settings, WaveStyle};
use crate::desktop;
use crate::skin::ORIGINALS;
use crate::sound::equalizer;
use crate::theme::Theme;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    pub name: SharedString,
    pub act: Act,
    /// Whether something that can be on or off is on.
    pub is_on: Option<bool>,
    /// The keys that do the same, or another hint.
    pub keys: &'static str,
}

impl Item {
    fn mark(&self) -> &'static str {
        if self.is_on == Some(true) { "✓" } else { "" }
    }
}

/// A skin that was found on this computer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    pub name: String,
    pub path: PathBuf,
}

/// The items of a menu. New skins go into `folder`.
#[must_use]
pub fn items(
    menu: Menu,
    settings: &Settings,
    skins: &[Found],
    folder: &Path,
    song: Option<&str>,
) -> Vec<Item> {
    let item = |name: &str, act: Act, keys| Item {
        name: name.to_owned().into(),
        is_on: act.is_on(settings),
        act,
        keys,
    };
    match menu {
        Menu::Main => vec![
            item("Play music…", Act::Find(Page::Search), "L"),
            item("Library…", Act::Find(Page::Library), "Shift+L"),
            item("Playback…", Act::Menu(Menu::Playback), ""),
            item("Equalizer", Act::Show(Pane::Equalizer), "Alt+G"),
            item("Playlist", Act::Show(Pane::List), "Alt+E"),
            item("Skins…", Act::Menu(Menu::Skins), "Alt+S"),
            item("Visualization…", Act::Menu(Menu::Pictures), ""),
            item("MilkDrop", Act::Milkdrop, "Ctrl+Shift+K"),
            item("Options…", Act::Menu(Menu::Options), ""),
            item("Settings and mount…", Act::Preferences, "Ctrl+P"),
            item("About YTMusicFS", Act::About, "Ctrl+F1"),
            item("Close", Act::Quit, "Alt+F4"),
        ],
        Menu::Playback => vec![
            item("Previous song", Act::Previous, "Z"),
            item("Play", Act::Play, "X"),
            item("Pause", Act::Pause, "C"),
            item("Stop", Act::Stop, "V"),
            item("Next song", Act::Next, "B"),
            item("Back 5 seconds", Act::Skip(-5), "Left"),
            item("Forward 5 seconds", Act::Skip(5), "Right"),
            item("Jump to a song…", Act::Find(Page::Jump), "J"),
            item("Open the page of the song", Act::Information, "Alt+3"),
        ],
        Menu::Options => vec![
            item("Settings and mount…", Act::Preferences, "Ctrl+P"),
            item("Skins…", Act::Menu(Menu::Skins), "Alt+S"),
            item("Show the time that is left", Act::CountDown, "Ctrl+T"),
            item("Double size", Act::DoubleSize, "Ctrl+D"),
            item("Show only the title", Act::Shade(Pane::Main), "Ctrl+W"),
            item("Shuffle", Act::Shuffle, "S"),
            item("Repeat", Act::Repeat, "R"),
            item(desktop::ABOVE[0], Act::KeepAbove, ""),
        ],
        Menu::Pictures => vec![
            item("Spectrum", Act::Picture(Picture::Spectrum), ""),
            item("Wave", Act::Picture(Picture::Wave), ""),
            item("Nothing", Act::Picture(Picture::Nothing), ""),
            item("Peaks", Act::Peaks, ""),
            item("Thin bars", Act::ThinBars, ""),
            item("Colors: normal", Act::Bars(BarStyle::Normal), ""),
            item("Colors: fire", Act::Bars(BarStyle::Fire), ""),
            item("Colors: line", Act::Bars(BarStyle::Line), ""),
            item("Wave: lines", Act::Wave(WaveStyle::Lines), ""),
            item("Wave: dots", Act::Wave(WaveStyle::Dots), ""),
            item("Wave: solid", Act::Wave(WaveStyle::Solid), ""),
        ],
        Menu::Skins => {
            let mut items = vec![
                item("Open a skin file…", Act::OpenSkin, ""),
                item("Find skins on the web", Act::MoreSkins, ""),
                item("YTMusicFS", Act::Skin(None), ""),
            ];
            let mut others: Vec<_> = skins.iter().collect();
            for original in &ORIGINALS {
                let file = original.file(folder);
                let count = others.len();
                others.retain(|skin| skin.path != file);
                items.push(if others.len() == count {
                    item(original.name, Act::GetSkin(original), "Download")
                } else {
                    item(original.name, Act::Skin(Some(file)), "")
                });
            }
            let others = others.into_iter();
            items.extend(others.map(|skin| {
                let act = Act::Skin(Some(skin.path.clone()));
                item(&skin.name, act, "")
            }));
            items
        }
        Menu::Presets => {
            let mut items = vec![item("Save as a preset…", Act::Find(Page::Preset), "Ctrl+S")];
            if let Some(song) = song {
                items.push(item("Save for this song", Act::KeepForSong, ""));
                if settings.songs_presets.contains_key(song) {
                    items.push(item("Forget for this song", Act::ForgetForSong, ""));
                }
            }
            let own = settings.presets.keys();
            items.extend(
                own.clone()
                    .map(|name| item(name, Act::Preset(name.clone()), "")),
            );
            items.extend(
                equalizer::presets().map(|(name, _)| item(name, Act::Preset(name.into()), "")),
            );
            items.extend(own.map(|name| {
                item(
                    &format!("Delete “{name}”"),
                    Act::ForgetPreset(name.clone()),
                    "",
                )
            }));
            items
        }
        Menu::Remove => vec![
            item("Remove repeated songs", Act::RemoveRepeated, ""),
            item("Remove songs that did not play", Act::RemoveFailed, ""),
        ],
        Menu::Sort => vec![
            item("Sort by title", Act::Sort(Order::Title), "Ctrl+Shift+1"),
            item("Sort by artist", Act::Sort(Order::Artist), "Ctrl+Shift+2"),
            item("Sort by length", Act::Sort(Order::Length), "Ctrl+Shift+3"),
            item("Reverse the order", Act::Sort(Order::Reverse), "Ctrl+R"),
            item("Mix", Act::Sort(Order::Random), "Ctrl+Shift+R"),
        ],
        Menu::Misc => vec![
            item("Jump to a song…", Act::Find(Page::Jump), "J"),
            item("Copy links", Act::CopyLinks, "Ctrl+C"),
            item("Move up", Act::Shift(false), "Alt+Up"),
            item("Move down", Act::Shift(true), "Alt+Down"),
        ],
        Menu::Song => vec![
            item("Play", Act::PlaySelected, "Enter"),
            item("Open the page of the song", Act::Information, "Alt+3"),
            item("Copy links", Act::CopyLinks, "Ctrl+C"),
            item("Remove", Act::RemoveSelected, "Delete"),
            item("Remove the others", Act::Crop, "Ctrl+Delete"),
        ],
    }
}

/// How high an item is, and how wide a menu.
const ROW: f32 = 48.;
const WIDTH: f32 = 340.;
/// The space above and below the items.
const EDGE: f32 = 8.;

/// A menu that is open.
pub struct Open {
    pub kind: Menu,
    pub items: Vec<Item>,
    /// The part of the player that it belongs to.
    pub place: Bounds<Pixels>,
    /// The one that the keyboard would choose.
    pub row: Option<usize>,
    /// Nothing until the desktop has opened it.
    pub window: Option<WindowHandle<View>>,
}

/// Closes the window of a menu. It can be gone already.
pub fn close(window: WindowHandle<View>, cx: &mut App) {
    let _gone = window.update(cx, |_, window, _| window.remove_window());
}

/// The size of a menu with this many items, and its corner on the screen, below a place in a
/// window with this origin. The corner is for X11, which leaves it to the program.
fn area(
    count: usize,
    place: Bounds<Pixels>,
    window: Point<Pixels>,
    screen: Option<Bounds<Pixels>>,
) -> (Size<Pixels>, Point<Pixels>) {
    let wanted = size(px(WIDTH), px(count as f32 * ROW + 2. * EDGE));
    let corner = window + place.bottom_left();
    screen.map_or((wanted, corner), |screen| {
        let wanted = wanted.min(&size(wanted.width, screen.size.height * 0.9));
        let last = screen.bottom_right() - point(wanted.width, wanted.height);
        (wanted, corner.min(&last).max(&screen.origin))
    })
}

impl Open {
    /// Opens a small window at the place of the menu.
    pub fn show(
        &self,
        player: &WeakEntity<Player>,
        parent: &Window,
        cx: &App,
    ) -> Task<anyhow::Result<WindowHandle<View>>> {
        let owner = parent.window_handle();
        let screen = parent.display(cx).map(|display| display.bounds());
        let (wanted, corner) = area(self.items.len(), self.place, parent.bounds().origin, screen);
        let anchored = WindowKind::AnchoredPopup(popup::PopupOptions {
            parent: owner,
            anchor_rect: self.place,
            anchor: popup::PopupAnchor::BottomLeft,
            gravity: popup::PopupGravity::BottomRight,
            constraint_adjustment: [
                popup::PopupConstraintAdjustment::SLIDE_X,
                popup::PopupConstraintAdjustment::SLIDE_Y,
                popup::PopupConstraintAdjustment::RESIZE_Y,
            ]
            .into_iter()
            .collect(),
            offset: Point::default(),
            // The keyboard stays with the player, which passes on what it says.
            grab: false,
        });
        let view = View {
            player: player.clone(),
            window: owner,
            scroll: ScrollHandle::new(),
        };
        let open = move |options, cx: &mut AsyncApp| {
            let view = view.clone();
            cx.update(|cx| {
                cx.open_window(options, |window, cx| cx.new(|cx| view.watch(window, cx)))
            })
        };
        cx.spawn(async move |cx| {
            let origin = Point::default();
            match open(options(anchored, Bounds::new(origin, wanted)), cx).await {
                Ok(window) => Ok(window),
                Err(_) => open(options(WindowKind::PopUp, Bounds::new(corner, wanted)), cx).await,
            }
        })
    }

    /// Moves to the next item, or to the one before.
    pub fn step(&mut self, down: bool, cx: &mut App) {
        let last = self.items.len().saturating_sub(1);
        let row = match (self.row, down) {
            (Some(row), true) if row < last => row + 1,
            (_, true) => 0,
            (Some(row), false) if row > 0 => row - 1,
            (_, false) => last,
        };
        self.row = Some(row);
        if let Some(window) = self.window {
            let _gone = window.update(cx, |view, _, cx| {
                view.scroll.scroll_to_item(row);
                cx.notify();
            });
        }
    }
}

fn options(kind: WindowKind, bounds: Bounds<Pixels>) -> WindowOptions {
    WindowOptions {
        window_bounds: Some(WindowBounds::Windowed(bounds)),
        kind,
        titlebar: None,
        focus: false,
        is_resizable: false,
        is_movable: false,
        window_background: WindowBackgroundAppearance::Transparent,
        window_decorations: Some(WindowDecorations::Client),
        app_id: Some(crate::window::APP_ID.into()),
        ..WindowOptions::default()
    }
}

/// What a menu looks like. The keyboard stays with the player.
#[derive(Clone)]
pub struct View {
    player: WeakEntity<Player>,
    window: AnyWindowHandle,
    scroll: ScrollHandle,
}

impl View {
    /// Gives the keyboard back to the player when a click brought it here.
    fn watch(self, window: &mut Window, cx: &mut Context<Self>) -> Self {
        cx.observe_window_activation(window, |view, window, cx| {
            let player = view.window;
            // The player can be closed already.
            if window.is_window_active() {
                let _gone = player.update(cx, |_, window, _| window.activate_window());
            } else {
                let _gone = view.player.update(cx, |_, cx| Player::leave(player, cx));
            }
        })
        .detach();
        self
    }
}

impl Render for View {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = Theme::of(window.appearance());
        let open = self.player.read_with(cx, |player, _| {
            let menu = player.menu.as_ref();
            menu.map(|menu| (menu.items.clone(), menu.row))
        });
        let (items, chosen) = open.ok().flatten().unwrap_or_default();
        let rows = items.into_iter().enumerate().map(|(index, item)| {
            let (player, hovered) = (self.player.clone(), self.player.clone());
            let picked = self.window;
            let act = item.act.clone();
            let is_chosen = chosen == Some(index);
            div()
                .id(index)
                .debug_selector(|| item.name.to_string())
                .role(Role::MenuItem)
                .aria_label(item.name.clone())
                .aria_description(item.keys)
                .when_some(item.is_on, |row, on| {
                    row.aria_toggled(if on { Toggled::True } else { Toggled::False })
                })
                .flex()
                .flex_none()
                .items_center()
                .gap_3()
                .h(px(ROW))
                .px_3()
                .rounded_lg()
                .cursor_pointer()
                .aria_selected(is_chosen)
                .when(is_chosen, |row| {
                    row.bg(theme.accent).text_color(theme.on_accent)
                })
                .child(div().w(px(16.)).flex_none().child(item.mark()))
                .child(div().flex_1().truncate().child(item.name.clone()))
                .child(div().flex_none().text_sm().child(desktop::keys(item.keys)))
                .on_hover(move |is_over, _, cx| {
                    let row = is_over.then_some(index);
                    let _closed = hovered.update(cx, |player, cx| player.point_at_item(row, cx));
                })
                .on_click(move |_, _, cx| {
                    let player = player.clone();
                    let _closed = picked.update(cx, |_, window, cx| {
                        player.update(cx, |player, cx| player.pick(act.clone(), window, cx))
                    });
                })
        });
        div()
            .id("menu")
            .role(Role::Menu)
            .size_full()
            .overflow_y_scroll()
            .track_scroll(&self.scroll)
            .p(px(EDGE))
            .flex()
            .flex_col()
            .rounded_lg()
            .border_1()
            .border_color(theme.border)
            .bg(theme.card)
            .text_color(theme.text)
            .children(rows)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::super::tests::{Stage, nodes, settings};
    use super::*;
    use crate::sound::equalizer::Sliders;
    use gpui::{Modifiers, TestAppContext};

    fn skins(names: &[&str]) -> Vec<Found> {
        let skins = names.iter().map(|name| Found {
            name: (*name).into(),
            path: format!("/skins/{name}.wsz").into(),
        });
        skins.collect()
    }

    fn names(menu: Menu, settings: &Settings, song: Option<&str>) -> Vec<String> {
        let skins = skins(&["Red"]);
        let items = items(menu, settings, &skins, Path::new("/skins"), song).into_iter();
        items.map(|item| item.name.to_string()).collect()
    }

    #[test]
    fn menus_have_what_belongs_to_them() {
        let settings = Settings::default();
        for (menu, first, count) in [
            (Menu::Main, "Play music…", 12),
            (Menu::Playback, "Previous song", 9),
            (Menu::Options, "Settings and mount…", 8),
            (Menu::Pictures, "Spectrum", 11),
            (Menu::Remove, "Remove repeated songs", 2),
            (Menu::Sort, "Sort by title", 5),
            (Menu::Misc, "Jump to a song…", 4),
            (Menu::Song, "Play", 5),
        ] {
            let names = names(menu, &settings, None);
            assert_eq!((names[0].as_str(), names.len()), (first, count));
        }
    }

    #[test]
    fn the_original_skins_are_downloaded_once() {
        let mut settings = Settings::default();
        let file = |name: &str| Some(format!("/skins/{name}.wsz").into());
        settings.skin = file("Winamp5 Classified");
        let mut found = skins(&["Blue", "Winamp5 Classified"]);
        // Someone else's skin with the same name is another one.
        let path = PathBuf::from("/other/Winamp 2.wsz");
        found.push(Found {
            name: "Winamp 2".into(),
            path: path.clone(),
        });
        let items = items(Menu::Skins, &settings, &found, Path::new("/skins"), None);
        let items = items.iter();
        let items: Vec<_> = items
            .map(|item| (item.name.as_ref(), item.act.clone(), item.mark(), item.keys))
            .collect();
        let get = |index: usize| Act::GetSkin(&ORIGINALS[index]);
        assert_eq!(
            items,
            [
                ("Open a skin file…", Act::OpenSkin, "", ""),
                ("Find skins on the web", Act::MoreSkins, "", ""),
                ("YTMusicFS", Act::Skin(None), "", ""),
                ("Winamp 2", get(0), "", "Download"),
                ("Winamp3 Classified", get(1), "", "Download"),
                ("Winamp5 Classified", Act::Skin(settings.skin), "✓", ""),
                ("Bento Classified", get(3), "", "Download"),
                ("Blue", Act::Skin(file("Blue")), "", ""),
                ("Winamp 2", Act::Skin(Some(path)), "", ""),
            ]
        );
    }

    #[test]
    fn presets_come_from_the_song_the_user_and_the_program() {
        let mut settings = Settings::default();
        let usual: Vec<_> = equalizer::presets().map(|preset| preset.0).collect();
        let expect = |settings: &Settings, song, before: &[&str], after: &[&str]| {
            let all = [&["Save as a preset…"], before, &usual, after].concat();
            assert_eq!(names(Menu::Presets, settings, song), all);
        };
        expect(&settings, None, &[], &[]);
        expect(&settings, Some("a"), &["Save for this song"], &[]);
        let sliders = Sliders::default();
        settings.songs_presets.insert("a".into(), sliders);
        settings.presets.insert("Mine".into(), sliders);
        let mine = ["Delete “Mine”"];
        let both = ["Save for this song", "Forget for this song", "Mine"];
        expect(&settings, Some("a"), &both, &mine);
        expect(&settings, Some("b"), &["Save for this song", "Mine"], &mine);
    }

    #[test]
    fn what_is_on_has_a_mark() {
        let mark = |is_on| {
            let item = Item {
                name: "Shuffle".into(),
                act: Act::Shuffle,
                is_on,
                keys: "S",
            };
            item.mark()
        };
        assert_eq!(
            [mark(Some(true)), mark(Some(false)), mark(None)],
            ["✓", "", ""]
        );
    }

    #[test]
    fn a_menu_is_only_a_menu() {
        let bounds = Bounds::new(point(px(1.), px(2.)), size(px(3.), px(4.)));
        let options = options(WindowKind::PopUp, bounds);
        assert_eq!(options.window_bounds.unwrap().get_bounds(), bounds);
        assert_eq!(options.kind, WindowKind::PopUp);
        assert!(options.titlebar.is_none());
        // The player keeps the keyboard.
        assert!(!options.focus);
        assert!(!options.is_resizable && !options.is_movable);
        assert_eq!(
            options.window_background,
            WindowBackgroundAppearance::Transparent
        );
        assert_eq!(options.window_decorations, Some(WindowDecorations::Client));
        assert_eq!(options.app_id.unwrap(), crate::window::APP_ID);
    }

    #[test]
    fn a_menu_stays_on_the_screen() {
        let screen = Bounds::new(point(px(100.), px(0.)), size(px(1000.), px(600.)));
        let place = |x: f32, y: f32| Bounds::new(point(px(x), px(y)), size(px(9.), px(9.)));
        let two = size(px(340.), px(112.));
        let window = point(px(150.), px(30.));
        for (x, y, corner) in [
            (50., 20., (200., 59.)),
            (850., 520., (760., 488.)),
            (-150., -120., (100., 0.)),
        ] {
            let corner = point(px(corner.0), px(corner.1));
            assert_eq!(area(2, place(x, y), window, Some(screen)), (two, corner));
        }
        // A long one scrolls.
        let (long, corner) = area(20, place(50., 20.), window, Some(screen));
        assert_eq!((long.height, corner.y), (px(540.), px(59.)));
        let usual = (size(px(340.), px(976.)), point(px(200.), px(59.)));
        assert_eq!(area(20, place(50., 20.), window, None), usual);
    }

    #[gpui::test]
    fn a_menu_shows_its_state(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings(""), cx);
        stage.keys("alt-f");
        let menu = stage.other();
        menu.simulate_accessibility_activation();
        let mut toggled = |name: &str| nodes(menu, name)[0]["toggled"].clone();
        assert_eq!(toggled("Playlist"), "True");
        assert!(toggled("Close").is_null());
        stage.perform(Act::Show(Pane::List));
        // An open menu does not change.
        assert_eq!(toggled("Playlist"), "True");
        stage.keys("escape alt-f");
        let menu = stage.other();
        menu.simulate_accessibility_activation();
        assert_eq!(nodes(menu, "Playlist")[0]["toggled"], "False");
        assert_eq!(nodes(menu, "Playlist")[0]["role"], "MenuItem");
        stage.keys("down");
        let mut is_chosen = |name: &str| nodes(menu, name)[0]["selected"].clone();
        assert_eq!(is_chosen("Playlist"), false);
        let first = stage.read(|player| player.menu.as_ref().unwrap().items[0].name.clone());
        assert_eq!(is_chosen(&first), true);
    }

    #[gpui::test]
    fn the_keyboard_scrolls_a_long_menu(cx: &TestAppContext) {
        let mut before = settings("");
        for name in ('a'..='z').map(String::from) {
            before.presets.insert(name, Sliders::default());
        }
        let mut stage = Stage::new(&before, cx);
        stage.keys("ctrl-tab s up");
        let last = "Delete “z”";
        let menu = stage.other();
        let height = menu.update(|window, _| window.viewport_size().height);
        let item = menu.debug_bounds(last).unwrap();
        assert!(item.bottom() <= height, "{item:?} {height:?}");
        stage.keys("down");
        let first = menu.debug_bounds("Save as a preset…").unwrap();
        assert!(first.top() >= px(0.) && menu.debug_bounds(last).unwrap().top() > height);
    }

    #[gpui::test]
    fn a_menu_can_be_closed_by_the_desktop(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings(""), cx);
        stage.keys("alt-f");
        let menu = stage.other();
        let item = menu.debug_bounds("Close").unwrap();
        menu.update(|window, _| window.remove_window());
        stage.keys("down escape");
        assert_eq!(stage.others().len(), 0);

        // The player is gone, but its menu is still there.
        stage.keys("alt-f");
        let menu = stage.other();
        stage.cx.update(|window, _| window.remove_window());
        menu.simulate_mouse_move(item.center(), None, Modifiers::none());
        menu.simulate_click(item.center(), Modifiers::none());
    }
}
