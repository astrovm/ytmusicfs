//! The menus, and the small windows that show them.

use std::path::PathBuf;

use gpui::{
    App, AppContext as _, AsyncApp, Bounds, Context, Pixels, Point, Role, ScrollHandle,
    SharedString, Task, Toggled, WeakEntity, Window, WindowBackgroundAppearance, WindowBounds,
    WindowDecorations, WindowHandle, WindowKind, WindowOptions, div, point, popup, prelude::*, px,
    size,
};

use super::Player;
use super::controls::{Act, Menu, Page, Pane};
use super::list::Order;
use super::settings::{BarStyle, Picture, Settings, WaveStyle};
use crate::sound::equalizer;
use crate::theme::Theme;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    pub name: SharedString,
    pub act: Act,
    /// Whether something that can be on or off is on.
    pub is_on: Option<bool>,
    pub keys: &'static str,
}

/// A skin that was found on this computer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    pub name: String,
    pub path: PathBuf,
}

/// The items of a menu.
#[must_use]
pub fn items(menu: Menu, settings: &Settings, skins: &[Found], song: Option<&str>) -> Vec<Item> {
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
            item("Keep above other windows…", Act::DesktopMenu, ""),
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
            let skins = skins.iter();
            items
                .extend(skins.map(|skin| item(&skin.name, Act::Skin(Some(skin.path.clone())), "")));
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
            item("Keep only the selected songs", Act::Crop, "Ctrl+Delete"),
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

impl Open {
    /// Opens a small window at the place of the menu.
    pub fn show(
        &self,
        player: &WeakEntity<Player>,
        parent: &Window,
        cx: &App,
    ) -> Task<anyhow::Result<WindowHandle<View>>> {
        let Some(owner) = parent.window_handle().downcast() else {
            return Task::ready(Err(anyhow::anyhow!("it does not belong to the player")));
        };
        let height = self.items.len() as f32 * ROW + 2. * EDGE;
        let screen = parent.display(cx).map(|display| display.bounds());
        let most = screen.map_or(px(height), |screen| screen.size.height * 0.9);
        let wanted = size(px(WIDTH), px(height).min(most));
        let options = move |kind, corner| WindowOptions {
            window_bounds: Some(WindowBounds::Windowed(Bounds::new(corner, wanted))),
            kind,
            titlebar: None,
            focus: false,
            is_resizable: false,
            is_movable: false,
            window_background: WindowBackgroundAppearance::Transparent,
            window_decorations: Some(WindowDecorations::Client),
            app_id: Some(crate::window::APP_ID.into()),
            ..WindowOptions::default()
        };
        let anchored = WindowKind::AnchoredPopup(popup::PopupOptions {
            parent: owner.into(),
            anchor_rect: self.place,
            anchor: popup::PopupAnchor::BottomLeft,
            gravity: popup::PopupGravity::BottomRight,
            constraint_adjustment: popup::PopupConstraintAdjustment::SLIDE_X
                | popup::PopupConstraintAdjustment::SLIDE_Y
                | popup::PopupConstraintAdjustment::RESIZE_Y,
            offset: Point::default(),
            // The keyboard stays with the player, which passes on what it says.
            grab: false,
        });
        // X11 leaves the place to the program.
        let corner = parent.bounds().origin + self.place.bottom_left();
        let corner = screen.map_or(corner, |screen| {
            let last = screen.bottom_right() - point(wanted.width, wanted.height);
            corner.min(&last).max(&screen.origin)
        });
        let view = View {
            player: player.clone(),
            window: owner,
            scroll: ScrollHandle::new(),
        };
        let open = move |options, cx: &mut AsyncApp| {
            let view = view.clone();
            cx.update(|cx| cx.open_window(options, |_, cx| cx.new(|_| view)))
        };
        cx.spawn(async move |cx| {
            let origin = Point::default();
            match open(options(anchored, origin), cx).await {
                Ok(window) => Ok(window),
                Err(_) => open(options(WindowKind::PopUp, corner), cx).await,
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

/// What a menu looks like. The keyboard stays with the player.
#[derive(Clone)]
pub struct View {
    player: WeakEntity<Player>,
    window: WindowHandle<Player>,
    scroll: ScrollHandle,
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
            let hovered = self.player.clone();
            let picked = self.window;
            let act = item.act.clone();
            div()
                .id(index)
                .debug_selector(|| item.name.to_string())
                .role(Role::MenuItem)
                .aria_label(item.name.clone())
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
                .when(chosen == Some(index), |row| {
                    row.bg(theme.accent).text_color(theme.on_accent)
                })
                .child(
                    div()
                        .w(px(16.))
                        .flex_none()
                        .when(item.is_on == Some(true), |mark| mark.child("✓")),
                )
                .child(div().flex_1().truncate().child(item.name.clone()))
                .child(div().flex_none().text_sm().child(item.keys))
                .on_hover(move |is_over, _, cx| {
                    let row = is_over.then_some(index);
                    let _closed = hovered.update(cx, |player, cx| player.point_at_item(row, cx));
                })
                .on_click(move |_, _, cx| {
                    let _closed = picked.update(cx, |player, window, cx| {
                        player.pick(act.clone(), window, cx);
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
