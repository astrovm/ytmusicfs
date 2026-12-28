//! The menus, and the small windows that show them.

use std::path::{Path, PathBuf};

use gpui::{
    AnyWindowHandle, App, AppContext as _, AsyncApp, Bounds, Context, Pixels, Point, Role,
    ScrollHandle, SharedString, Size, Task, Toggled, WeakEntity, Window,
    WindowBackgroundAppearance, WindowBounds, WindowDecorations, WindowHandle, WindowKind,
    WindowOptions, div, point, popup, prelude::*, px, size,
};

use super::controls::{Act, Menu, Page, Pane};
use super::list::Order;
use super::settings::{BarStyle, ORIGINAL, Picture, SIZES, STAYS, Settings, WaveStyle};
use super::similar::Which;
use super::{Player, count};
use crate::desktop;
use crate::skin::ORIGINALS;
use crate::sound::equalizer;
use crate::theme::Theme;
use crate::visual::film::can_hide;
use crate::visual::show::Step;
use crate::visual::view::{LEAVE_WHOLE, WHOLE};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    pub name: SharedString,
    pub act: Act,
    /// Whether something that can be on or off is on.
    pub is_on: Option<bool>,
    /// The keys that do the same, or what is chosen in the menu that it opens.
    pub hint: SharedString,
    /// The first item of a group has a line above it, and maybe the name of the group.
    pub above: Option<&'static str>,
}

impl Item {
    fn new(name: impl Into<SharedString>, act: Act) -> Self {
        Self {
            name: name.into(),
            is_on: None,
            hint: desktop::keys(act.keys()),
            act,
            above: None,
        }
    }

    fn hint(self, hint: impl Into<SharedString>) -> Self {
        Self {
            hint: hint.into(),
            ..self
        }
    }

    /// What is on its left.
    fn mark(&self) -> &'static str {
        match self.act {
            Act::Back => "‹",
            _ if self.is_on == Some(true) => "✓",
            _ => "",
        }
    }

    /// What is on its right.
    fn end(&self) -> &'static str {
        if matches!(self.act, Act::Menu(_)) {
            "›"
        } else {
            ""
        }
    }

    /// How high it is, with what is above it.
    fn height(&self) -> f32 {
        ROW + match self.above {
            None => 0.,
            Some("") => LINE,
            Some(_) => TITLE,
        }
    }
}

/// A skin that was found on this computer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    pub name: String,
    pub path: PathBuf,
}

/// What the items of a menu depend on.
#[derive(Clone, Copy)]
pub struct Known<'a> {
    pub settings: &'a Settings,
    pub skins: &'a [Found],
    /// New skins go into this folder.
    pub folder: &'a Path,
    /// The ID of the current song.
    pub song: Option<&'a str>,
    /// Whether MilkDrop fills the screen.
    pub is_whole: bool,
    /// Whether the account likes the current song.
    pub is_liked: bool,
    /// How many songs are selected, and whether the account likes the first one.
    pub selected: usize,
    pub is_selected_liked: bool,
    /// Whether there is a playlist from before a mix, or the mix itself.
    pub has_other: bool,
    /// The preset that MilkDrop shows, if there is one.
    pub preset: &'static str,
    /// The menu that opened this one.
    pub parent: Option<Menu>,
}

type Group = (&'static str, Vec<Item>);

/// What can be chosen in the settings, with a title.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Card {
    pub title: &'static str,
    pub groups: Vec<Group>,
}

/// The choices of the menus that change how the player looks, for the settings.
#[must_use]
pub fn cards(known: &Known) -> Vec<Card> {
    let known = Known {
        // The settings have all of them already.
        parent: Some(Menu::Main),
        ..*known
    };
    let part = |menu, wants: fn(&Act) -> bool| {
        let groups = groups(menu, &known).into_iter();
        let groups = groups.map(move |(title, mut items)| {
            items.retain(|item| wants(&item.act));
            (title, items)
        });
        groups.filter(|(_, items)| !items.is_empty())
    };
    let any = |_: &Act| true;
    let is_window = |act: &Act| matches!(act, Act::Show(_));
    let windows = part(Menu::Main, is_window).chain(part(Menu::Options, any));
    let mut cards = [
        ("Windows", windows.collect::<Vec<_>>()),
        (
            "Size",
            part(Menu::Size, |act| matches!(act, Act::Size(_))).collect(),
        ),
        (
            "Playback",
            part(Menu::Playback, |act| *act == Act::GoOn).collect(),
        ),
        ("Skin", part(Menu::Skins, any).collect()),
        (
            "Visualization",
            part(Menu::Pictures, |act| {
                !matches!(act, Act::Show(_) | Act::Menu(_))
            })
            .collect(),
        ),
        (
            "MilkDrop",
            part(Menu::Milkdrop, |act| {
                matches!(act, Act::Stay(_) | Act::ShowPresets)
            })
            // One has the name of the preset that is shown now.
            .map(|(_, items)| ("", items))
            .collect(),
        ),
    ]
    .map(|(title, groups)| Card { title, groups });
    let groups = cards.iter_mut().flat_map(|card| &mut card.groups);
    for item in groups.flat_map(|group| &mut group.1) {
        item.is_on = item.act.is_on(known.settings);
    }
    for (_, items) in &mut cards[0].groups {
        // On Linux, only the window that is used can be kept above the others.
        items.retain(|item| item.is_on.is_some());
    }
    cards.into()
}

/// The items of a menu.
#[must_use]
pub fn items(menu: Menu, known: &Known) -> Vec<Item> {
    let mut groups = groups(menu, known);
    if let Some(parent) = known.parent {
        let back = Item::new("Back", Act::Back).hint(parent.name());
        groups.insert(0, ("", vec![back]));
    }
    let groups = groups.into_iter().filter(|group| !group.1.is_empty());
    let mut all = Vec::new();
    for (title, mut items) in groups {
        let is_first = all.is_empty() && title.is_empty();
        if let Some(first) = items.first_mut().filter(|_| !is_first) {
            first.above = Some(title);
        }
        all.append(&mut items);
    }
    for item in &mut all {
        item.is_on = item.act.is_on(known.settings);
    }
    all
}

/// The groups of items, some with a name.
fn groups(menu: Menu, known: &Known) -> Vec<Group> {
    let item = |name: &'static str, act| Item::new(name, act);
    let menu_item = |menu: Menu| item(menu.name(), Act::Menu(menu));
    let settings = known.settings;
    let size = || menu_item(Menu::Size).hint(format!("{}%", settings.size()));
    match menu {
        Menu::Main => vec![
            (
                "",
                vec![
                    item("Search music…", Act::Find(Page::Search)),
                    item("Your library…", Act::Find(Page::Library)),
                    item("Mixes for you…", Act::Find(Page::Mixes)),
                    item("Add copied links", Act::Paste),
                ],
            ),
            (
                "",
                vec![
                    item("Equalizer", Act::Show(Pane::Equalizer)),
                    item("Playlist", Act::Show(Pane::List)),
                    item("MilkDrop", Act::Show(Pane::Milkdrop)),
                ],
            ),
            (
                "",
                vec![
                    menu_item(Menu::Now),
                    menu_item(Menu::Playback),
                    menu_item(Menu::Pictures).hint(settings.picture.name()),
                    menu_item(Menu::Skins),
                    size(),
                    menu_item(Menu::Options),
                ],
            ),
            (
                "",
                vec![
                    item("Settings…", Act::Preferences),
                    item("About YTMusicFS", Act::About),
                    item("Close", Act::Quit),
                ],
            ),
        ],
        Menu::Playback => vec![
            (
                "",
                vec![
                    item("Previous song", Act::Previous),
                    item("Play", Act::Play),
                    item("Pause", Act::Pause),
                    item("Stop", Act::Stop),
                    item("Next song", Act::Next),
                ],
            ),
            (
                "",
                vec![
                    item("Stop after this song", Act::StopAfter),
                    item("Fade out and stop", Act::FadeOut),
                ],
            ),
            (
                "",
                vec![
                    item("Back 5 seconds", Act::Skip(-5)),
                    item("Forward 5 seconds", Act::Skip(5)),
                    item("Jump to a time…", Act::Find(Page::Time)),
                ],
            ),
            (
                "",
                vec![
                    item("First song", Act::First),
                    item("Back 10 songs", Act::Songs(-10)),
                    item("Forward 10 songs", Act::Songs(10)),
                    item("Jump to a song…", Act::Find(Page::Jump)),
                ],
            ),
            (
                "",
                vec![
                    item("Shuffle", Act::Shuffle),
                    item("Repeat", Act::Repeat),
                    item("Go on with similar songs", Act::GoOn),
                ],
            ),
            ("", other_list(known)),
        ],
        Menu::Now => vec![
            (
                "",
                vec![
                    known.song.map_or_else(
                        || item("Like", Act::Like),
                        |song| like(known.is_liked, |liked| Act::LikeSong(song.into(), liked)),
                    ),
                    item("Play a mix of it", Act::Mix(Which::Playing)),
                    item(
                        "Open the page of the song",
                        Act::Information(Which::Playing),
                    ),
                ],
            ),
            ("", other_list(known)),
        ],
        Menu::Likes => {
            let songs = count(known.selected, "song");
            vec![(
                "",
                vec![
                    Item::new(format!("Like {songs}"), Act::LikeSelected(true)),
                    Item::new(
                        format!("Remove the likes of {songs}"),
                        Act::LikeSelected(false),
                    ),
                ],
            )]
        }
        Menu::Options => {
            // The menu above has these too.
            let mut groups = if known.parent.is_some() {
                Vec::new()
            } else {
                vec![
                    ("", vec![item("Settings…", Act::Preferences)]),
                    ("", vec![size(), menu_item(Menu::Skins)]),
                ]
            };
            groups.push((
                "",
                vec![
                    item("Show the time that is left", Act::CountDown),
                    item("Show only the title", Act::Shade(Pane::Main)),
                    item(desktop::ABOVE[0], Act::KeepAbove),
                ],
            ));
            groups
        }
        Menu::Size => {
            let sizes = SIZES.map(|size| {
                Item::new(format!("{size}%"), Act::Size(size)).hint(if size == ORIGINAL {
                    "Like Winamp"
                } else if !settings.has_place_for(size) {
                    "Larger than the screen"
                } else {
                    ""
                })
            });
            vec![
                (
                    "",
                    vec![
                        item("Larger", Act::Grow(true)),
                        item("Smaller", Act::Grow(false)),
                    ],
                ),
                ("", sizes.into()),
            ]
        }
        Menu::Pictures => vec![
            (
                "Show",
                [Picture::Spectrum, Picture::Wave, Picture::Nothing]
                    .map(|picture| item(picture.name(), Act::Picture(picture)))
                    .into(),
            ),
            (
                "Spectrum",
                vec![
                    item("Peaks", Act::Peaks),
                    item("Thin bars", Act::ThinBars),
                    item("Usual colors", Act::Bars(BarStyle::Normal)),
                    item("Fire", Act::Bars(BarStyle::Fire)),
                    item("One color for each bar", Act::Bars(BarStyle::Line)),
                ],
            ),
            (
                "Wave",
                vec![
                    item("Lines", Act::Wave(WaveStyle::Lines)),
                    item("Dots", Act::Wave(WaveStyle::Dots)),
                    item("Solid", Act::Wave(WaveStyle::Solid)),
                ],
            ),
            (
                Menu::Milkdrop.name(),
                vec![
                    item("Show MilkDrop", Act::Show(Pane::Milkdrop)),
                    item("Presets and full screen", Act::Menu(Menu::Milkdrop)),
                ],
            ),
        ],
        Menu::Milkdrop => milkdrop(known),
        Menu::Skins => skins(known),
        Menu::Presets => presets(known),
        Menu::Remove => vec![(
            "",
            vec![
                item("Remove repeated songs", Act::RemoveRepeated),
                item("Remove songs that did not play", Act::RemoveFailed),
            ],
        )],
        Menu::Sort => vec![(
            "",
            vec![
                item("Sort by title", Act::Sort(Order::Title)),
                item("Sort by artist", Act::Sort(Order::Artist)),
                item("Sort by length", Act::Sort(Order::Length)),
                item("Reverse the order", Act::Sort(Order::Reverse)),
                item("Random order", Act::Sort(Order::Random)),
            ],
        )],
        Menu::Misc => vec![(
            "",
            vec![
                item("Jump to a song…", Act::Find(Page::Jump)),
                item("Play next", Act::PlayNext),
                item("Copy links", Act::CopyLinks),
                item("Move up", Act::Shift(false)),
                item("Move down", Act::Shift(true)),
            ],
        )],
        Menu::Song => vec![
            (
                "",
                vec![
                    item("Play", Act::PlaySelected),
                    item("Play next", Act::PlayNext),
                    item(
                        if known.selected > 1 {
                            "Play a mix of the first one"
                        } else {
                            "Play a mix of it"
                        },
                        Act::Mix(Which::Selected),
                    ),
                ],
            ),
            (
                "",
                vec![
                    if known.selected > 1 {
                        let songs = count(known.selected, "song");
                        Item::new(
                            format!("{} of {songs}", Menu::Likes.name()),
                            Act::Menu(Menu::Likes),
                        )
                    } else {
                        like(known.is_selected_liked, Act::LikeSelected)
                    },
                    item(
                        "Open the page of the song",
                        Act::Information(Which::Selected),
                    ),
                    item("Copy links", Act::CopyLinks),
                ],
            ),
            (
                "",
                vec![
                    item("Remove", Act::RemoveSelected),
                    item("Remove the others", Act::Crop),
                ],
            ),
        ],
    }
}

/// Likes one song, or not anymore.
fn like(is_liked: bool, act: impl Fn(bool) -> Act) -> Item {
    let name = if is_liked { "Remove the like" } else { "Like" };
    Item::new(name, act(!is_liked))
}

/// The way back from a mix.
fn other_list(known: &Known) -> Vec<Item> {
    let name = match (known.settings.is_mix, known.settings.is_other_mix) {
        (true, false) => "Go back to your playlist",
        (false, false) => "Go to your other playlist",
        (false, true) => "Go back to the mix",
        (true, true) => "Go to the other mix",
    };
    let items = known.has_other.then(|| Item::new(name, Act::OtherList));
    items.into_iter().collect()
}

fn milkdrop(known: &Known) -> Vec<Group> {
    let mut presets = Vec::new();
    if !known.preset.is_empty() {
        presets.extend([
            Item::new("Next preset", Act::Step(Step::Next)),
            Item::new("Previous preset", Act::Step(Step::Previous)),
        ]);
    }
    if can_hide(known.preset, known.settings) {
        presets.push(Item::new("Do not show again", Act::HidePreset));
    }
    if !known.settings.hidden_presets.is_empty() {
        presets.push(Item::new("Show all again", Act::ShowPresets));
    }
    let other = if known.settings.is_out {
        "Show in the player"
    } else {
        "In its own window"
    };
    let whole = if known.is_whole { LEAVE_WHOLE } else { WHOLE };
    let mut places = vec![
        Item::new(whole, Act::FillScreen),
        Item::new(other, Act::OwnWindow),
    ];
    if Act::Show(Pane::Milkdrop).is_on(known.settings) == Some(true) {
        places.push(Item::new("Close MilkDrop", Act::CloseMilkdrop));
    }
    vec![
        (known.preset, presets),
        (
            "",
            STAYS
                .map(|(stay, name)| Item::new(name, Act::Stay(stay)))
                .into(),
        ),
        ("", places),
    ]
}

fn skins(known: &Known) -> Vec<Group> {
    let mut others: Vec<_> = known.skins.iter().collect();
    let mut usual = vec![Item::new("YTMusicFS", Act::Skin(None))];
    for original in &ORIGINALS {
        let file = original.file(known.folder);
        let count = others.len();
        others.retain(|skin| skin.path != file);
        usual.push(if others.len() == count {
            Item::new(original.name, Act::GetSkin(original)).hint("Download")
        } else {
            Item::new(original.name, Act::Skin(Some(file)))
        });
    }
    let others = others.into_iter().map(|skin| {
        let act = Act::Skin(Some(skin.path.clone()));
        Item::new(skin.name.clone(), act)
    });
    vec![
        ("", usual),
        ("On this computer", others.collect()),
        (
            "More",
            vec![
                Item::new("Open a skin file…", Act::OpenSkin),
                Item::new("Find skins on the web", Act::MoreSkins),
            ],
        ),
    ]
}

fn presets(known: &Known) -> Vec<Group> {
    let mut keep = vec![Item::new("Save as a preset…", Act::Find(Page::Preset))];
    if let Some(song) = known.song {
        keep.push(Item::new("Save for this song", Act::KeepForSong));
        if known.settings.songs_presets.contains_key(song) {
            keep.push(Item::new("Forget for this song", Act::ForgetForSong));
        }
    }
    let own = known.settings.presets.keys();
    let yours = own
        .clone()
        .map(|name| Item::new(name.clone(), Act::Preset(name.clone())));
    let usual = equalizer::presets().map(|(name, _)| Item::new(name, Act::Preset(name.into())));
    let old = own.map(|name| {
        let act = Act::ForgetPreset(name.clone());
        Item::new(format!("Delete “{name}”"), act)
    });
    vec![
        ("", keep),
        ("Your presets", yours.collect()),
        ("Presets", usual.collect()),
        ("Delete", old.collect()),
    ]
}

/// How high an item is, and how wide a menu.
const ROW: f32 = 48.;
const WIDTH: f32 = 340.;
/// How high the line between two groups is, and one with a name below it.
const LINE: f32 = 9.;
const TITLE: f32 = 36.;
/// The space above and below the items.
const EDGE: f32 = 8.;

/// A menu that is open.
pub struct Open {
    pub kind: Menu,
    pub items: Vec<Item>,
    /// The menus that led here.
    pub trail: Vec<Menu>,
    /// The part of the player that it belongs to.
    pub place: Bounds<Pixels>,
    /// The one that the keyboard would choose.
    pub row: Option<usize>,
    /// Nothing until the desktop has opened it.
    pub window: Option<WindowHandle<View>>,
    /// Where the pointer was last.
    pub pointer: Option<Point<Pixels>>,
    /// Whether the pointer was used after the keyboard.
    pub is_pointing: bool,
}

/// Closes the window of a menu. It can be gone already.
pub fn close(window: WindowHandle<View>, cx: &mut App) {
    let _gone = window.update(cx, |_, window, _| window.remove_window());
}

/// The size of a menu whose items are this high together, and its corner on the screen, below a
/// place in a window with this origin. The corner is for X11, which leaves it to the program.
fn area(
    height: f32,
    place: Bounds<Pixels>,
    window: Point<Pixels>,
    screen: Option<Bounds<Pixels>>,
) -> (Size<Pixels>, Point<Pixels>) {
    let wanted = size(px(WIDTH), px(height + 2. * EDGE));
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
        let screen = super::screen_of(parent, cx);
        let height = self.items.iter().map(Item::height).sum();
        let (wanted, corner) = area(height, self.place, parent.bounds().origin, screen);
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
        self.is_pointing = false;
        if let Some(window) = self.window {
            let _gone = window.update(cx, |view, _, cx| {
                view.scroll.scroll_to_item(row);
                cx.notify();
            });
        }
    }

    /// An item is below the pointer. Returns whether that chooses it: an item can also come there
    /// when the menu opens, or when the keyboard moves the items.
    pub fn point_at(&mut self, row: usize, place: Option<Point<Pixels>>) -> bool {
        if let Some(place) = place {
            // A new window also hears about a pointer that rests.
            let earlier = self.pointer.replace(place);
            self.is_pointing |= earlier.is_some_and(|earlier| earlier != place);
        }
        self.is_pointing && self.row.replace(row) != Some(row)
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
        let mut group = "";
        let rows = items.into_iter().enumerate().map(|(index, item)| {
            group = item.above.unwrap_or(group);
            let label = match group {
                "" => item.name.clone(),
                // Nobody hears the title above the items.
                group => format!("{group}: {}", item.name).into(),
            };
            let [player, moved, scrolled] = [(); 3].map(|()| self.player.clone());
            let picked = self.window;
            let act = item.act.clone();
            let is_chosen = chosen == Some(index);
            let row = div()
                .id(index)
                .debug_selector(|| item.name.to_string())
                .role(Role::MenuItem)
                .aria_label(label)
                .aria_description(item.hint.clone())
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
                .child(div().flex_none().text_sm().child(item.hint.clone()))
                .when(!item.end().is_empty(), |row| {
                    let end = div().flex_none().child(item.end());
                    row.child(end.debug_selector(|| format!("end {index}")))
                })
                .on_mouse_move(move |event, _, cx| {
                    let place = Some(event.position);
                    let _closed =
                        moved.update(cx, |player, cx| player.point_at_item(index, place, cx));
                })
                .on_hover(move |is_over, _, cx| {
                    if *is_over {
                        let _closed =
                            scrolled.update(cx, |player, cx| player.point_at_item(index, None, cx));
                    }
                })
                .on_click(move |_, _, cx| {
                    let player = player.clone();
                    let _closed = picked.update(cx, |_, window, cx| {
                        player.update(cx, |player, cx| player.pick(act.clone(), window, cx))
                    });
                });
            let line = item.above.map(|title| {
                let line = div().border_t_1().border_color(theme.border);
                let line = line.debug_selector(|| format!("line {index}"));
                // The first group has nothing to be separated from.
                let line = (index > 0).then_some(line);
                let space = div().h(px(item.height() - ROW)).pt_1();
                space.children(line).when(!title.is_empty(), |line| {
                    let name = div().px_3().pt_2().text_xs().truncate().child(title);
                    let name = name.debug_selector(|| format!("title {title}"));
                    line.child(name.text_color(theme.muted))
                })
            });
            div().flex_none().children(line).child(row)
        });
        let left = self.player.clone();
        div()
            .id("menu")
            .role(Role::Menu)
            .on_hover(move |is_over, _, cx| {
                if !is_over {
                    let _closed = left.update(cx, Player::point_at_nothing);
                }
            })
            .size_full()
            .overflow_y_scroll()
            .track_scroll(&self.scroll)
            // The border has a pixel too.
            .p(px(EDGE - 1.))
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
    use super::super::view;
    use super::*;
    use crate::sound::equalizer::Sliders;
    use crate::visual::show;
    use gpui::{Modifiers, TestAppContext};

    fn skins(names: &[&str]) -> Vec<Found> {
        let skins = names.iter().map(|name| Found {
            name: (*name).into(),
            path: format!("/skins/{name}.wsz").into(),
        });
        skins.collect()
    }

    fn known<'a>(settings: &'a Settings, skins: &'a [Found]) -> Known<'a> {
        Known {
            settings,
            skins,
            folder: Path::new("/skins"),
            song: None,
            is_whole: false,
            is_liked: false,
            selected: 1,
            is_selected_liked: false,
            has_other: false,
            preset: "",
            parent: None,
        }
    }

    /// The names in a menu, with a line for every new group.
    fn names(menu: Menu, known: &Known) -> Vec<String> {
        let mut names = Vec::new();
        for item in items(menu, known) {
            names.extend(item.above.map(|title| format!("--{title}")));
            names.push(item.name.to_string());
        }
        names
    }

    #[test]
    fn menus_have_what_belongs_to_them() {
        let settings = Settings::default();
        let mut known = known(&settings, &[]);
        for (menu, first, items, groups) in [
            (Menu::Main, "Search music…", 16, 3),
            (Menu::Playback, "Previous song", 17, 4),
            (Menu::Now, "Like", 3, 0),
            (Menu::Options, "Settings…", 6, 2),
            (Menu::Size, "Larger", 10, 1),
            (Menu::Pictures, "--Show", 13, 4),
            (Menu::Remove, "Remove repeated songs", 2, 0),
            (Menu::Sort, "Sort by title", 5, 0),
            (Menu::Misc, "Jump to a song…", 5, 0),
            (Menu::Song, "Play", 8, 2),
            (Menu::Milkdrop, STAYS[0].1, 7, 1),
        ] {
            let names = names(menu, &known);
            assert_eq!(names[0], first);
            let lines = names.iter().filter(|name| name.starts_with("--")).count();
            assert_eq!((names.len() - lines, lines), (items, groups), "{menu:?}");
        }
        assert!(names(Menu::Pictures, &known).contains(&"--MilkDrop".into()));
        // Nothing is there twice on the way.
        known.parent = Some(Menu::Main);
        assert_eq!(
            names(Menu::Options, &known),
            [
                "Back",
                "--",
                "Show the time that is left",
                "Show only the title",
                desktop::ABOVE[0],
            ]
        );
        let back = &items(Menu::Options, &known)[0];
        assert_eq!((back.mark(), back.end(), &*back.hint), ("‹", "", "Menu"));
    }

    #[test]
    fn menus_know_what_the_account_likes() {
        let mut settings = Settings::default();
        let has = |menu, known: &Known, name: &str, act: &Act| {
            let items = items(menu, known);
            items
                .iter()
                .any(|item| item.name == name && item.act == *act)
        };
        let mut now = known(&settings, &[]);
        assert!(has(Menu::Now, &now, "Like", &Act::Like));
        now.song = Some("a");
        for (is_liked, name) in [(false, "Like"), (true, "Remove the like")] {
            (now.is_liked, now.is_selected_liked) = (is_liked, !is_liked);
            let act = Act::LikeSong("a".into(), !is_liked);
            assert!(has(Menu::Now, &now, name, &act));
            assert!(!has(Menu::Song, &now, name, &Act::LikeSelected(!is_liked)));
            now.is_selected_liked = is_liked;
            assert!(has(Menu::Song, &now, name, &Act::LikeSelected(!is_liked)));
        }
        assert!(has(
            Menu::Song,
            &now,
            "Play a mix of it",
            &Act::Mix(Which::Selected)
        ));
        now.selected = 2;
        let several = "Play a mix of the first one";
        assert!(has(Menu::Song, &now, several, &Act::Mix(Which::Selected)));
        assert!(has(
            Menu::Song,
            &now,
            "Likes of 2 songs",
            &Act::Menu(Menu::Likes)
        ));
        for (is_mix, is_other_mix, name) in [
            (true, false, "Go back to your playlist"),
            (false, false, "Go to your other playlist"),
            (false, true, "Go back to the mix"),
            (true, true, "Go to the other mix"),
        ] {
            (settings.is_mix, settings.is_other_mix) = (is_mix, is_other_mix);
            let mut known = known(&settings, &[]);
            for menu in [Menu::Now, Menu::Playback] {
                known.has_other = false;
                assert!(
                    items(menu, &known)
                        .iter()
                        .all(|item| item.act != Act::OtherList)
                );
                known.has_other = true;
                let items = items(menu, &known);
                assert_eq!(items.last().unwrap().name, name);
            }
        }
    }

    #[test]
    fn only_a_milkdrop_that_is_there_can_be_closed() {
        let mut settings = Settings::default();
        let end = |settings: &Settings| {
            let items = items(Menu::Milkdrop, &known(settings, &[]));
            let last = items.last().unwrap();
            (last.name.to_string(), last.mark())
        };
        assert_eq!(end(&settings), ("In its own window".into(), ""));
        settings.is_out = true;
        // It is no switch.
        assert_eq!(end(&settings), ("Close MilkDrop".into(), ""));
    }

    #[test]
    fn the_menu_of_milkdrop_is_about_its_preset() {
        let mut settings = Settings::default();
        let first = |settings: &Settings, preset| {
            let known = Known {
                preset,
                ..known(settings, &[])
            };
            let mut names = names(Menu::Milkdrop, &known);
            let end = names.iter().skip(1).position(|name| name.starts_with("--"));
            names.truncate(end.unwrap() + 1);
            names.join(", ")
        };
        let before = "--Ana, Next preset, Previous preset, Do not show again";
        assert_eq!(first(&settings, "Ana"), before);
        settings.hidden_presets.insert("Bob".into());
        assert_eq!(first(&settings, "Ana"), format!("{before}, Show all again"));
        settings.hidden_presets = show::names().skip(1).map(String::from).collect();
        let last = "--Ana, Next preset, Previous preset, Show all again";
        assert_eq!(first(&settings, "Ana"), last);
    }

    #[test]
    fn menus_say_what_is_chosen() {
        let settings = Settings {
            size: Some(150),
            picture: Picture::Wave,
            ..Settings::default()
        };
        let known = known(&settings, &[]);
        let hint = |menu, known: &Known, act: Act| {
            let items = items(menu, known);
            let item = items.iter().find(|item| item.act == act).unwrap();
            (item.hint.to_string(), item.mark(), item.end())
        };
        let hints = |screen| {
            let settings = Settings {
                screen,
                ..settings.clone()
            };
            let known = Known {
                settings: &settings,
                ..known
            };
            SIZES.map(|size| hint(Menu::Size, &known, Act::Size(size)).0)
        };
        for (menu, expected) in [(Menu::Size, "150%"), (Menu::Pictures, "Wave")] {
            let hint = hint(Menu::Main, &known, Act::Menu(menu));
            assert_eq!(hint, (expected.into(), "", "›"));
        }
        let chosen = hint(Menu::Size, &known, Act::Size(150));
        assert_eq!(chosen, (String::new(), "✓", ""));
        assert_eq!(hints(None), ["Like Winamp", "", "", "", "", "", "", ""]);
        let large = "Larger than the screen";
        assert_eq!(
            hints(Some(size(px(1000.), px(811.)))),
            ["Like Winamp", "", "", "", large, large, large, large]
        );
        // Even the original one can be too large.
        assert_eq!(hints(Some(size(px(1.), px(1.))))[0], "Like Winamp");
    }

    /// The menus say which keys do the same, so they have to be right.
    #[test]
    fn the_keys_in_the_menus_work() {
        let settings = Settings::default();
        let mut known = known(&settings, &[]);
        known.song = Some("a");
        known.preset = "Ana";
        let menus = [
            Menu::Main,
            Menu::Playback,
            Menu::Options,
            Menu::Size,
            Menu::Skins,
            Menu::Pictures,
            Menu::Presets,
            Menu::Remove,
            Menu::Sort,
            Menu::Misc,
            Menu::Song,
            Menu::Now,
            Menu::Milkdrop,
        ];
        let acts = menus
            .into_iter()
            .flat_map(|menu| items(menu, &known))
            .map(|item| item.act)
            // These are opened by the window itself, or closed by the desktop.
            .filter(|act| !matches!(act, Act::Menu(_) | Act::Quit));
        let others = [
            Act::Minimize,
            Act::Clear,
            Act::SelectAll,
            Act::SelectOthers,
            Act::OpenList,
            Act::SaveList,
            Act::Step(Step::Cut),
        ];
        let mut count = 0;
        for act in acts.chain(others).filter(|act| !act.keys().is_empty()) {
            count += 1;
            let name = act.keys().to_lowercase().replace('+', "-");
            let name = name.replace("---", "--").replace("ctrl---", "ctrl--");
            let name = if act == Act::Grow(true) {
                "ctrl-+"
            } else {
                &name
            };
            let pane = match act {
                Act::Find(Page::Preset) => Pane::Equalizer,
                Act::PlaySelected | Act::PlayNext | Act::RemoveSelected | Act::Crop => Pane::List,
                Act::Information(Which::Selected) => Pane::List,
                Act::Step(_) | Act::FillScreen => Pane::Milkdrop,
                _ => Pane::Main,
            };
            let found = view::act_in(pane, name).or_else(|| view::act(name, pane));
            let act = match act {
                // The key is about whatever plays now.
                Act::LikeSong(..) => Act::Like,
                act => act,
            };
            assert_eq!(found, Some(act), "{name}");
        }
        assert_eq!(count, 62);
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
        let known = known(&settings, &found);
        let items = items(Menu::Skins, &known);
        let items = items.iter();
        let items: Vec<_> = items
            .map(|item| (&*item.name, item.act.clone(), item.mark(), &*item.hint))
            .collect();
        let get = |index: usize| Act::GetSkin(&ORIGINALS[index]);
        assert_eq!(
            items,
            [
                ("YTMusicFS", Act::Skin(None), "", ""),
                ("Winamp 2", get(0), "", "Download"),
                ("Winamp3 Classified", get(1), "", "Download"),
                (
                    "Winamp5 Classified",
                    Act::Skin(settings.skin.clone()),
                    "✓",
                    ""
                ),
                ("Bento Classified", get(3), "", "Download"),
                ("Blue", Act::Skin(file("Blue")), "", ""),
                ("Winamp 2", Act::Skin(Some(path)), "", ""),
                ("Open a skin file…", Act::OpenSkin, "", ""),
                ("Find skins on the web", Act::MoreSkins, "", ""),
            ]
        );
        let names = names(Menu::Skins, &known);
        assert_eq!((&*names[5], &*names[8]), ("--On this computer", "--More"));
    }

    #[test]
    fn presets_come_from_the_song_the_user_and_the_program() {
        let mut settings = Settings::default();
        let usual: Vec<_> = equalizer::presets().map(|preset| preset.0).collect();
        let expect = |settings: &Settings, song, before: &[&str], after: &[&str]| {
            let first: &[&str] = &["Save as a preset…"];
            let all = [first, before, &["--Presets"], &usual, after].concat();
            let known = Known {
                song,
                ..known(settings, &[])
            };
            assert_eq!(names(Menu::Presets, &known), all);
        };
        expect(&settings, None, &[], &[]);
        expect(&settings, Some("a"), &["Save for this song"], &[]);
        let sliders = Sliders::default();
        settings.songs_presets.insert("a".into(), sliders);
        settings.presets.insert("Mine".into(), sliders);
        let after = ["--Delete", "Delete “Mine”"];
        let (save, forget) = ("Save for this song", "Forget for this song");
        let mine = "--Your presets";
        expect(&settings, Some("a"), &[save, forget, mine, "Mine"], &after);
        expect(&settings, Some("b"), &[save, mine, "Mine"], &after);
    }

    #[test]
    fn what_is_on_has_a_mark() {
        let mark = |is_on| {
            let mut item = Item::new("Shuffle", Act::Shuffle);
            item.is_on = is_on;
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
            assert_eq!(area(96., place(x, y), window, Some(screen)), (two, corner));
        }
        // A long one scrolls.
        let (long, corner) = area(960., place(50., 20.), window, Some(screen));
        assert_eq!((long.height, corner.y), (px(540.), px(59.)));
        let usual = (size(px(340.), px(976.)), point(px(200.), px(59.)));
        assert_eq!(area(960., place(50., 20.), window, None), usual);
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

    /// Nobody hears what is above an item, and **Lines** alone says nothing.
    #[gpui::test]
    fn a_screen_reader_says_the_group_too(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings(""), cx);
        stage.keys("alt-f");
        stage.pick("Visualization");
        let menu = stage.other();
        menu.simulate_accessibility_activation();
        for name in ["Spectrum: Fire", "Wave: Lines", "Wave: Solid"] {
            assert_eq!(nodes(menu, name)[0]["role"], "MenuItem", "{name}");
        }
        stage.keys("escape alt-f");
        let menu = stage.other();
        menu.simulate_accessibility_activation();
        assert_eq!(nodes(menu, "Close").len(), 1);
    }

    /// The names of the groups, and which items open another menu.
    #[gpui::test]
    fn someone_sees_groups_and_what_opens(cx: &TestAppContext) {
        let mut stage = Stage::new(&settings(""), cx);
        let has = |stage: &Stage, what: String| {
            let menu = stage.other();
            menu.debug_bounds(what.leak()).is_some()
        };
        stage.keys("alt-f");
        let opens = stage.read(|player| {
            let items = player.menu.as_ref().unwrap().items.iter();
            let opens = items.map(|item| matches!(item.act, Act::Menu(_)));
            opens.collect::<Vec<_>>()
        });
        assert!(opens.contains(&true) && opens.contains(&false));
        for (row, opens) in opens.into_iter().enumerate() {
            assert_eq!(has(&stage, format!("end {row}")), opens, "{row}");
        }
        assert!(!has(&stage, "title ".into()));
        stage.pick("Visualization");
        for title in ["Spectrum", "Wave"] {
            assert!(has(&stage, format!("title {title}")), "{title}");
        }
    }

    /// The settings are not about the preset that is shown now.
    #[test]
    fn the_settings_do_not_name_a_preset() {
        let mut settings = Settings::default();
        settings.hidden_presets.insert("Bob".into());
        let cards = cards(&Known {
            preset: "Ana",
            ..known(&settings, &[])
        });
        let card = cards.iter().find(|card| card.title == "MilkDrop").unwrap();
        let groups = card.groups.iter();
        let groups: Vec<_> = groups.map(|group| (group.0, &*group.1[0].name)).collect();
        assert_eq!(groups, [("", "Show all again"), ("", STAYS[0].1)]);
    }

    /// The settings do not lead to themselves, and have the sizes and the skins already.
    #[test]
    fn the_settings_have_nothing_twice() {
        let settings = Settings::default();
        let cards = cards(&known(&settings, &[]));
        let mut groups = cards.iter().flat_map(|card| &card.groups);
        assert!(groups.all(|group| !group.1.is_empty()));
        let mut acts = vec![
            Act::Show(Pane::Equalizer),
            Act::Show(Pane::List),
            Act::Show(Pane::Milkdrop),
            Act::CountDown,
            Act::Shade(Pane::Main),
        ];
        // Elsewhere only the desktop knows it.
        if desktop::is_above(&settings).is_some() {
            acts.push(Act::KeepAbove);
        }
        let items = cards[0].groups.iter().flat_map(|group| &group.1);
        assert!(items.map(|item| &item.act).eq(&acts));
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
