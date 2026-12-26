//! The window that finds music: a search, links, the library, and the songs in the playlist.

use gpui::accesskit::Live;
use gpui::{
    AnyElement, App, AppContext as _, Context, Entity, Focusable as _, KeyDownEvent, Role,
    ScrollHandle, SharedString, Task, Window, div, prelude::*, px,
};

use crate::field::Field;
use crate::frame;
use crate::player::controls::Page;
use crate::player::view::key_name;
use crate::player::{Player, count, draw};
use crate::sound::music::{Folder, Kind, Music, Song};
use crate::theme::Theme;
use crate::widgets::{Press, SPACE, announced, button, choice, row, text};

/// The title of the window.
pub const NAME: &str = "YTMusicFS music";

/// Something that can be opened to see its songs.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Opened {
    name: SharedString,
    songs: Vec<Song>,
}

/// More rows than this would make the window slow. Nobody reads that far.
const MOST_ROWS: usize = 500;

pub struct Finder {
    music: Music,
    player: Entity<Player>,
    page: Page,
    field: Entity<Field>,
    folders: Option<Vec<Folder>>,
    /// The songs that were found, or those of a folder.
    opened: Option<Opened>,
    /// What it does now, or why it did not work.
    message: Option<(SharedString, bool)>,
    /// The request that runs. A new one ends it.
    task: Option<Task<()>>,
    scroll: ScrollHandle,
}

const TABS: [(Page, &str); 3] = [
    (Page::Search, "Search"),
    (Page::Library, "Library"),
    (Page::Jump, "Playlist"),
];

impl Finder {
    pub fn new(
        page: Page,
        music: Music,
        player: Entity<Player>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        cx.observe(&player, |_, _, cx| cx.notify()).detach();
        let field = cx.new(|cx| Field::new("", cx));
        cx.observe(&field, |_, _, cx| cx.notify()).detach();
        let mut finder = Self {
            music,
            player,
            page,
            field,
            folders: None,
            opened: None,
            message: None,
            task: None,
            scroll: ScrollHandle::new(),
        };
        finder.show(page, window, cx);
        finder
    }

    /// Goes to a page.
    pub fn show(&mut self, page: Page, window: &mut Window, cx: &mut Context<Self>) {
        self.page = page;
        self.opened = None;
        self.message = None;
        self.task = None;
        let name = match page {
            Page::Search | Page::Library => "Search for songs, or paste a link",
            Page::Jump => "Find in the playlist",
            Page::Preset => "Name of the preset",
        };
        self.field.update(cx, |field, cx| field.reset(name, cx));
        window.focus(&self.field.focus_handle(cx), cx);
        if page == Page::Library && self.folders.is_none() {
            self.load(false, window, cx);
        }
        cx.notify();
    }

    /// Asks the command for something in the background.
    fn ask<T: Send + 'static>(
        &mut self,
        message: impl Into<SharedString>,
        request: impl FnOnce(&Music) -> Result<T, String> + Send + 'static,
        done: impl FnOnce(&mut Self, T) + 'static,
        window: &Window,
        cx: &mut Context<Self>,
    ) {
        self.message = Some((message.into(), false));
        let music = self.music.clone();
        let answer = cx.background_spawn(async move { request(&music) });
        self.task = Some(cx.spawn_in(window, async move |this, cx| {
            let answer = answer.await;
            // Fails when the window is closed.
            let _closed = this.update(cx, |this, cx| {
                this.message = None;
                match answer {
                    Ok(answer) => done(this, answer),
                    Err(error) => this.message = Some((error.into(), true)),
                }
                this.scroll = ScrollHandle::new();
                cx.notify();
            });
        }));
        cx.notify();
    }

    /// Gets the folders of the library.
    fn load(&mut self, new: bool, window: &Window, cx: &mut Context<Self>) {
        self.ask(
            "Opening the library…",
            move |music| music.folders(new),
            |this, folders| this.folders = Some(folders),
            window,
            cx,
        );
    }

    /// Does what the text says.
    fn submit(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let words = self.field.read(cx).text().trim().to_owned();
        match self.page {
            Page::Jump => {
                let first = self.matches(cx).into_iter().next();
                if let Some((id, ..)) = first {
                    self.player.update(cx, |player, cx| {
                        player.play(id);
                        cx.notify();
                    });
                    window.remove_window();
                }
            }
            _ if words.is_empty() => {}
            Page::Preset => {
                self.player.update(cx, |player, _| {
                    let sliders = player.settings.sliders;
                    player.settings.presets.insert(words, sliders);
                });
                window.remove_window();
            }
            Page::Search | Page::Library => {
                self.page = Page::Search;
                let name = SharedString::from(words.clone());
                self.ask(
                    "Searching…",
                    move |music| music.find(&words),
                    |this, songs| this.opened = Some(Opened { name, songs }),
                    window,
                    cx,
                );
            }
        }
    }

    /// Shows the songs of a folder.
    fn open(&mut self, folder: Folder, window: &Window, cx: &mut Context<Self>) {
        let name = SharedString::from(folder.name);
        self.ask(
            format!("Opening {name}…"),
            move |music| music.songs(&folder.path),
            |this, songs| this.opened = Some(Opened { name, songs }),
            window,
            cx,
        );
    }

    /// Adds a whole folder to the playlist.
    fn add_folder(&mut self, folder: Folder, plays: bool, window: &Window, cx: &mut Context<Self>) {
        let name = folder.name;
        self.message = Some((format!("Adding {name}…").into(), false));
        let music = self.music.clone();
        let songs = cx.background_spawn(async move { music.songs(&folder.path) });
        self.task = Some(cx.spawn_in(window, async move |this, cx| {
            let songs = songs.await;
            let _closed = this.update(cx, |this, cx| match songs {
                Ok(songs) => this.add(songs, plays, cx),
                Err(error) => {
                    this.message = Some((error.into(), true));
                    cx.notify();
                }
            });
        }));
        cx.notify();
    }

    fn add(&mut self, songs: Vec<Song>, plays: bool, cx: &mut Context<Self>) {
        let message = match songs.len() {
            0 => "There are no songs here".to_owned(),
            number => format!("Added to the playlist: {}", count(number, "song")),
        };
        self.message = Some((message.into(), false));
        self.player
            .update(cx, |player, cx| player.add(songs, plays, cx));
        cx.notify();
    }

    /// The songs in the playlist with all these words: their IDs, rows and names.
    fn matches(&self, cx: &App) -> Vec<(u64, usize, String)> {
        let words = self.field.read(cx).text().to_lowercase();
        let entries = self.player.read(cx).list.entries().iter().enumerate();
        let found = entries.filter_map(|(row, entry)| {
            let name = entry.song.name();
            let small = name.to_lowercase();
            let has_all = words.split_whitespace().all(|word| small.contains(word));
            has_all.then_some((entry.id, row, name))
        });
        found.take(MOST_ROWS).collect()
    }

    fn press(
        cx: &Context<Self>,
        press: impl Fn(&mut Self, &mut Window, &mut Context<Self>) + 'static,
    ) -> Press {
        Box::new(cx.listener(move |this, _, window, cx| press(this, window, cx)))
    }

    /// A line with a name and the things that can be done with it.
    fn line(
        index: usize,
        name: String,
        detail: String,
        theme: Theme,
        buttons: Vec<AnyElement>,
    ) -> AnyElement {
        div()
            .id(index)
            .role(Role::ListItem)
            .aria_label(name.clone())
            .flex()
            .flex_none()
            .items_center()
            .gap_3()
            .child(div().flex_1().min_w_0().truncate().child(name))
            .child(div().flex_none().text_color(theme.muted).child(detail))
            .children(buttons)
            .into_any_element()
    }

    /// A small button that belongs to something with a name.
    fn small(
        id: (&'static str, usize),
        word: &'static str,
        name: &str,
        theme: Theme,
        press: Press,
    ) -> AnyElement {
        crate::widgets::control(
            id,
            &format!("{word}: {name}"),
            Role::Button,
            theme,
            Some(press),
        )
        .px_3()
        .border_color(theme.border)
        .hover(move |style| style.bg(theme.hover))
        .child(word)
        .into_any_element()
    }

    fn songs(opened: &Opened, theme: Theme, cx: &Context<Self>) -> Vec<AnyElement> {
        let lines = opened
            .songs
            .iter()
            .take(MOST_ROWS)
            .enumerate()
            .map(|(index, song)| {
                let act = |plays| {
                    let song = song.clone();
                    Self::press(cx, move |this, _, cx| {
                        this.add(vec![song.clone()], plays, cx)
                    })
                };
                let name = song.name();
                let time = song.seconds.map(draw::clock).unwrap_or_default();
                let buttons = vec![
                    Self::small(("play", index), "Play", &name, theme, act(true)),
                    Self::small(("add", index), "Add", &name, theme, act(false)),
                ];
                Self::line(index, name, time, theme, buttons)
            });
        lines.collect()
    }

    fn library(&self, theme: Theme, cx: &Context<Self>) -> Vec<AnyElement> {
        let folders = self.folders.iter().flatten().enumerate();
        let lines = folders.map(|(index, folder)| {
            let act = |plays| {
                let folder = folder.clone();
                Self::press(cx, move |this, window, cx| {
                    this.add_folder(folder.clone(), plays, window, cx)
                })
            };
            let open = folder.clone();
            let open = Self::press(cx, move |this, window, cx| {
                this.open(open.clone(), window, cx)
            });
            let kind = match folder.kind {
                Kind::Liked => "",
                Kind::Playlist => "Playlist",
                Kind::Album => "Album",
            };
            let buttons = vec![
                Self::small(("open", index), "Open", &folder.name, theme, open),
                Self::small(("play", index), "Play", &folder.name, theme, act(true)),
                Self::small(("add", index), "Add", &folder.name, theme, act(false)),
            ];
            Self::line(index, folder.name.clone(), kind.into(), theme, buttons)
        });
        lines.collect()
    }

    fn jump(&self, theme: Theme, cx: &Context<Self>) -> Vec<AnyElement> {
        let lines = self.matches(cx).into_iter().enumerate();
        let lines = lines.map(|(index, (id, row, name))| {
            let play = Self::press(cx, move |this, _, cx| {
                this.player.update(cx, |player, cx| {
                    player.play(id);
                    cx.notify();
                });
            });
            let button = Self::small(("play", index), "Play", &name, theme, play);
            Self::line(
                index,
                format!("{}. {name}", row + 1),
                String::new(),
                theme,
                vec![button],
            )
        });
        lines.collect()
    }

    /// What can be done with everything on the page.
    fn heading(&self, theme: Theme, cx: &Context<Self>) -> Option<AnyElement> {
        if let Some(opened) = &self.opened {
            let act = |plays| {
                let songs = opened.songs.clone();
                Self::press(cx, move |this, _, cx| this.add(songs.clone(), plays, cx))
            };
            let mut buttons = Vec::new();
            if self.page == Page::Library {
                let back = Self::press(cx, |this, _, cx| {
                    this.opened = None;
                    cx.notify();
                });
                buttons.push(button("back", "Back", false, theme, Some(back)).into_any_element());
            }
            if !opened.songs.is_empty() {
                buttons.push(
                    button("play-all", "Play all", true, theme, Some(act(true))).into_any_element(),
                );
                buttons.push(
                    button("add-all", "Add all", false, theme, Some(act(false))).into_any_element(),
                );
            }
            let name = format!("{} ({})", opened.name, count(opened.songs.len(), "song"));
            let title = div().text_lg().child(text("opened", name));
            return Some(
                div()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .child(title)
                    .child(row(buttons))
                    .into_any_element(),
            );
        }
        let new = Self::press(cx, |this, window, cx| this.load(true, window, cx));
        let new = button("new", "Look for changes", false, theme, Some(new));
        (self.page == Page::Library).then(|| row([new.into_any_element()]).into_any_element())
    }
}

impl Render for Finder {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = Theme::of(window.appearance());
        let page = self.page;
        let tabs = TABS.map(|(tab, name)| {
            let show = Self::press(cx, move |this, window, cx| this.show(tab, window, cx));
            choice(name, name, Role::Tab, tab == page, theme, Some(show)).into_any_element()
        });
        let submit = Self::press(cx, Self::submit);
        let name = match page {
            Page::Search | Page::Library => "Search",
            Page::Jump => "Play",
            Page::Preset => "Save",
        };
        let message = self.message.clone().map(|(words, failed)| {
            let color = if failed { theme.bad } else { theme.muted };
            let id = div()
                .id("message")
                .role(Role::Status)
                .aria_label(words.clone());
            let line = announced(id, Live::Polite).text_color(color).child(words);
            let help = failed.then(|| {
                let settings = Self::press(cx, |this, _, cx| {
                    this.player.update(cx, |player, cx| player.show_panel(cx));
                });
                button(
                    "settings",
                    "Open the settings",
                    false,
                    theme,
                    Some(settings),
                )
            });
            div()
                .flex()
                .flex_col()
                .items_start()
                .gap_2()
                .child(line)
                .children(help)
        });
        let lines = match (page, &self.opened) {
            (Page::Preset, _) => Vec::new(),
            (Page::Jump, _) => self.jump(theme, cx),
            (_, Some(opened)) => Self::songs(opened, theme, cx),
            (Page::Library, None) => self.library(theme, cx),
            (Page::Search, None) => Vec::new(),
        };
        let body = div()
            .id("finder")
            .size_full()
            .flex()
            .flex_col()
            .gap_3()
            .p(SPACE)
            .bg(theme.background)
            .text_color(theme.text)
            .on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                let is_writing = this.field.focus_handle(cx).is_focused(window);
                match key_name(&event.keystroke).as_str() {
                    "enter" if is_writing => this.submit(window, cx),
                    "escape" | "ctrl-w" => window.remove_window(),
                    "ctrl-q" => cx.quit(),
                    "shift-tab" => window.focus_prev(cx),
                    "tab" => window.focus_next(cx),
                    _ => {}
                }
            }))
            .when(page != Page::Preset, |body| {
                let tabs = div().id("tabs").role(Role::TabList).child(row(tabs));
                body.child(tabs)
            })
            .child(div().flex().gap_2().child(self.field.clone()).child(button(
                "submit",
                name,
                true,
                theme,
                Some(submit),
            )))
            .children(message)
            .children(self.heading(theme, cx))
            .child(
                div()
                    .id("lines")
                    .role(Role::List)
                    .flex_1()
                    .min_h_0()
                    .overflow_y_scroll()
                    .track_scroll(&self.scroll)
                    .flex()
                    .flex_col()
                    .gap(px(4.))
                    .children(lines),
            );
        frame::around(NAME, body, theme, window)
    }
}
