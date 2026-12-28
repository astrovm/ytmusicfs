//! The window that finds music: a search, links, the library, and the songs in the playlist.

use gpui::accesskit::Live;
use gpui::{
    AnyElement, App, AppContext as _, Context, Entity, Focusable as _, KeyDownEvent, Role,
    ScrollHandle, SharedString, Task, Window, div, prelude::*, px, rems,
};

use crate::field::Field;
use crate::frame;
use crate::player::controls::Page;
use crate::player::similar::{Answer, added};
use crate::player::view::key_name;
use crate::player::{Player, count, draw};
use crate::sound::music::{Folder, Kind, Music, Song};
use crate::theme::Theme;
use crate::widgets::{
    Press, SPACE, TextSize, announced, button, choice, row, settings_button, text,
};
use crate::window::finder_size;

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
    mixes: Option<Vec<Folder>>,
    /// The songs that were found, or those of a folder.
    opened: Option<Opened>,
    /// What it does now, or why it did not work.
    message: Option<(SharedString, bool)>,
    /// The request that runs. A new one ends it.
    task: Option<Task<()>>,
    scroll: ScrollHandle,
    text_size: TextSize,
}

const TABS: [(Page, &str); 4] = [
    (Page::Search, "Search"),
    (Page::Library, "Library"),
    (Page::Mixes, "Mixes"),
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
            mixes: None,
            opened: None,
            message: None,
            task: None,
            scroll: ScrollHandle::new(),
            text_size: TextSize::USUAL,
        };
        finder.show(page, window, cx);
        finder
    }

    /// Goes to a page that someone wants from outside. The window gets the size for it.
    pub fn turn_to(&mut self, page: Page, window: &mut Window, cx: &mut Context<Self>) {
        let was_question = self.page.is_question();
        self.show(page, window, cx);
        if page.is_question() != was_question {
            self.fit(window);
        }
    }

    /// Gives the window the size for this page.
    fn fit(&self, window: &mut Window) {
        let text = if self.page.is_question() {
            // Nothing in it scrolls, so it grows with its text.
            self.text_size / TextSize::USUAL
        } else {
            1.
        };
        window.resize(finder_size(self.page).map(|side| side * text));
    }

    /// Goes to a page.
    pub fn show(&mut self, page: Page, window: &mut Window, cx: &mut Context<Self>) {
        self.page = page;
        self.opened = None;
        self.message = None;
        self.task = None;
        let name = match page {
            Page::Search | Page::Library | Page::Mixes => "Search for songs, or paste a link",
            Page::Jump => "Find in the playlist",
            Page::Preset => "Name of the preset",
            Page::Time => "Time in the song, for example 1:30",
        };
        self.field.update(cx, |field, cx| field.reset(name, cx));
        window.focus(&self.field.focus_handle(cx), cx);
        if self.has_folders() && self.folders().is_none() {
            self.load(false, window, cx);
        }
        cx.notify();
    }

    /// Asks the command for something that this window shows.
    fn ask<T: Send + 'static>(
        &mut self,
        message: impl Into<SharedString>,
        request: impl FnOnce(&Music) -> Result<T, String> + Send + 'static,
        done: impl FnOnce(&mut Self, T, &mut Context<Self>) + 'static,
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
                    Ok(answer) => {
                        done(this, answer, cx);
                        this.scroll = ScrollHandle::new();
                    }
                    Err(error) => this.message = Some((error.into(), true)),
                }
                cx.notify();
            });
        }));
        cx.notify();
    }

    /// The account can be another one now, with other folders.
    pub fn forget(&mut self, window: &Window, cx: &mut Context<Self>) {
        (self.folders, self.mixes) = (None, None);
        if self.has_folders() {
            self.opened = None;
            self.load(false, window, cx);
        }
    }

    /// Whether this page has things with songs in them.
    const fn has_folders(&self) -> bool {
        matches!(self.page, Page::Library | Page::Mixes)
    }

    /// Those of this page, if someone has asked for them already.
    const fn folders(&self) -> Option<&Vec<Folder>> {
        match self.page {
            Page::Mixes => self.mixes.as_ref(),
            _ => self.folders.as_ref(),
        }
    }

    /// Gets the folders of the library, or the mixes.
    fn load(&mut self, new: bool, window: &Window, cx: &mut Context<Self>) {
        if self.page == Page::Mixes {
            self.ask(
                "Looking for your mixes…",
                Music::mixes,
                |this, mixes, _| this.mixes = Some(mixes),
                window,
                cx,
            );
            return;
        }
        self.ask(
            "Opening the library…",
            move |music| music.folders(new),
            move |this, folders, cx| {
                this.folders = Some(folders);
                if new {
                    this.player.update(cx, |player, _| player.forget_likes());
                }
            },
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
            Page::Time => {
                let result = self.player.update(cx, |player, cx| {
                    cx.notify();
                    player.go_to_time(&words)
                });
                match result {
                    Ok(()) => window.remove_window(),
                    Err(error) => {
                        self.message = Some((error.into(), true));
                        cx.notify();
                    }
                }
            }
            Page::Search | Page::Library | Page::Mixes => {
                self.page = Page::Search;
                let name = SharedString::from(words.clone());
                self.ask(
                    "Searching…",
                    move |music| music.find(&words),
                    |this, songs, _| this.opened = Some(Opened { name, songs }),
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
            |this, songs, _| this.opened = Some(Opened { name, songs }),
            window,
            cx,
        );
    }

    /// Adds a whole folder to the playlist.
    fn add_folder(&mut self, folder: Folder, plays: bool, window: &Window, cx: &mut Context<Self>) {
        self.message = Some((format!("Adding {}…", folder.name).into(), false));
        let answer = self
            .player
            .update(cx, |player, cx| player.add_folder(folder, plays, cx));
        self.wait(answer, window, cx);
    }

    fn add(&mut self, songs: Vec<Song>, plays: bool, cx: &mut Context<Self>) {
        self.message = Some((added(songs.len()).into(), false));
        self.player
            .update(cx, |player, cx| player.add(songs, plays, cx));
        cx.notify();
    }

    /// Puts a song after the current one.
    fn add_next(&mut self, song: Song, cx: &mut Context<Self>) {
        self.message = Some((format!("Comes next: {}", song.name()).into(), false));
        self.player
            .update(cx, |player, cx| player.add_next(vec![song], cx));
        cx.notify();
    }

    /// Plays a song and similar ones, instead of what is in the playlist.
    fn mix(&mut self, song: Song, window: &Window, cx: &mut Context<Self>) {
        let words = format!("Looking for songs like {}…", song.title);
        self.message = Some((words.into(), false));
        let answer = self.player.update(cx, |player, cx| player.mix_of(song, cx));
        self.wait(answer, window, cx);
    }

    /// Shows what the player says once it has the songs. It goes on without this window.
    fn wait(&mut self, answer: Answer, window: &Window, cx: &mut Context<Self>) {
        self.task = Some(cx.spawn_in(window, async move |this, cx| {
            // The player is gone when there is no answer, and this window when it cannot be shown.
            if let Ok(answer) = answer.await {
                let _closed = this.update(cx, |this, cx| {
                    this.message = Some(match answer {
                        Ok(words) => (words.into(), false),
                        Err(error) => (error.into(), true),
                    });
                    cx.notify();
                });
            }
        }));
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
            // With large text, the buttons go below the name.
            .flex_wrap()
            .items_center()
            .gap_3()
            .child(div().flex_1().min_w(rems(9.)).truncate().child(name))
            .child(div().flex_none().text_color(theme.muted).child(detail))
            .child(div().flex().flex_none().gap_3().children(buttons))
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
                let next = song.clone();
                let next = Self::press(cx, move |this, _, cx| this.add_next(next.clone(), cx));
                let mix = song.clone();
                let mix = Self::press(cx, move |this, window, cx| {
                    this.mix(mix.clone(), window, cx)
                });
                let name = song.name();
                let time = song.seconds.map(draw::clock).unwrap_or_default();
                let buttons = vec![
                    Self::small(("play", index), "Play", &name, theme, act(true)),
                    Self::small(("next", index), "Next", &name, theme, next),
                    Self::small(("add", index), "Add", &name, theme, act(false)),
                    Self::small(("mix", index), "Mix", &name, theme, mix),
                ];
                Self::line(index, name, time, theme, buttons)
            });
        lines.collect()
    }

    fn resize_text(&mut self, size: TextSize, window: &mut Window, cx: &mut Context<Self>) {
        self.text_size = size;
        if self.page.is_question() {
            self.fit(window);
        }
        cx.notify();
    }

    fn library(&self, theme: Theme, cx: &Context<Self>) -> Vec<AnyElement> {
        let folders = self.folders().into_iter().flatten().enumerate();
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
                Kind::Liked | Kind::Mix => "",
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

    /// What to say, and whether it is bad news.
    fn message(&self) -> Option<(SharedString, bool)> {
        // Everybody has a library.
        let is_shown = self.page == Page::Mixes && self.opened.is_none();
        let has_none = is_shown && self.mixes.as_ref().is_some_and(Vec::is_empty);
        let nothing = || ("YouTube Music has no mixes for you yet".into(), false);
        self.message.clone().or_else(|| has_none.then(nothing))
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
            if self.has_folders() {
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
        self.has_folders()
            .then(|| row([new.into_any_element()]).into_any_element())
    }
}

impl Render for Finder {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = Theme::of(window.appearance());
        self.text_size.apply(window);
        let page = self.page;
        let tabs = TABS.map(|(tab, name)| {
            let show = Self::press(cx, move |this, window, cx| this.show(tab, window, cx));
            choice(name, name, Role::Tab, tab == page, theme, Some(show)).into_any_element()
        });
        let submit = Self::press(cx, Self::submit);
        let name = match page {
            Page::Search | Page::Library | Page::Mixes => "Search",
            Page::Jump => "Play",
            Page::Preset => "Save",
            Page::Time => "Go",
        };
        let message = self.message().map(|(words, failed)| {
            let color = if failed { theme.bad } else { theme.muted };
            let id = div()
                .id("message")
                .debug_selector(|| "message".into())
                .role(Role::Status)
                .aria_label(words.clone());
            let line = announced(id, Live::Polite).text_color(color);
            let line = line.child(words.clone());
            let help = (failed && !page.is_question()).then(|| {
                let ours = || {
                    let settings = Self::press(cx, |this, _, cx| {
                        this.player.update(cx, |player, cx| player.show_panel(cx));
                    });
                    let name = "Open the settings";
                    button("settings", name, false, theme, Some(settings))
                };
                settings_button(&words, theme).unwrap_or_else(ours)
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
            (Page::Preset | Page::Time, _) => Vec::new(),
            (Page::Jump, _) => self.jump(theme, cx),
            (_, Some(opened)) => Self::songs(opened, theme, cx),
            (Page::Library | Page::Mixes, None) => self.library(theme, cx),
            (Page::Search, None) => Vec::new(),
        };
        // Lines stay where they are when a message comes, because people click twice.
        let (above, below) = if lines.is_empty() {
            (message, None)
        } else {
            (None, message)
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
            .when(!page.is_question(), |body| {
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
            .children(above)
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
            )
            .children(below);
        // The frame has a button too.
        frame::around(NAME, body, theme, window).on_key_down(cx.listener(
            |this, event: &KeyDownEvent, window, cx| {
                let is_writing = this.field.focus_handle(cx).is_focused(window);
                match key_name(&event.keystroke).as_str() {
                    "enter" if is_writing => {
                        // Otherwise it would write a space too.
                        cx.stop_propagation();
                        this.submit(window, cx);
                    }
                    "escape" | "ctrl-w" => window.remove_window(),
                    "ctrl-q" => cx.quit(),
                    "ctrl-=" | "ctrl-+" | "ctrl-shift-=" | "ctrl-shift-+" => {
                        this.resize_text(this.text_size.larger(), window, cx);
                    }
                    "ctrl--" => this.resize_text(this.text_size.smaller(), window, cx),
                    "ctrl-0" => this.resize_text(TextSize::USUAL, window, cx),
                    "shift-tab" => window.focus_prev(cx),
                    "tab" => window.focus_next(cx),
                    _ => {}
                }
            },
        ))
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::frame::tests::focus_the_frame;
    use crate::player::controls::Act;
    use crate::player::tests::{Stage, nodes, settings, tunes};
    use crate::sound::deck::State;
    use gpui::{KeyUpEvent, Keystroke, Modifiers, TestAppContext, VisualTestContext, size};
    use serde_json::{Value, json};
    use ytmusicfs::system::FILES_AND_FOLDERS;

    /// The finder on a page, and the player it belongs to.
    struct Desk {
        stage: Stage,
        finder: Entity<Finder>,
        cx: &'static mut VisualTestContext,
    }

    impl Desk {
        fn new(page: Page, songs: &str, cx: &TestAppContext) -> Self {
            Self::with(Stage::new(&settings(songs), cx), page)
        }

        fn with(mut stage: Stage, page: Page) -> Self {
            stage.perform(Act::Find(page));
            let cx = stage.other();
            cx.simulate_accessibility_activation();
            let window = stage.others()[0].downcast::<Finder>().unwrap();
            let finder = window.update(cx, |_, _, cx| cx.entity()).unwrap();
            Self { stage, finder, cx }
        }

        fn answer(&self, request: &str, answer: &Value) {
            let path = self.stage.fake.path(&format!("{request}.json"));
            std::fs::write(path, answer.to_string()).unwrap();
        }

        fn click(&mut self, name: &'static str) {
            let bounds = self.cx.debug_bounds(name);
            let bounds = bounds.unwrap_or_else(|| panic!("no {name}"));
            self.cx.simulate_click(bounds.center(), Modifiers::none());
            self.stage.settle();
        }

        /// Goes to the field and writes something.
        fn write(&mut self, words: &str) {
            let field = self
                .finder
                .read_with(self.cx, |finder, _| finder.field.clone());
            self.cx
                .update(|window, cx| window.focus(&field.focus_handle(cx), cx));
            self.cx.simulate_input(words);
        }

        /// Whether the keyboard writes in the field.
        fn is_writing(&mut self) -> bool {
            let field = self
                .finder
                .read_with(self.cx, |finder, _| finder.field.clone());
            self.cx
                .update(|window, cx| field.focus_handle(cx).is_focused(window))
        }

        fn has(&mut self, name: &'static str) -> bool {
            self.cx.debug_bounds(name).is_some()
        }

        fn keys(&mut self, keys: &'static str) {
            for key in keys.split(' ') {
                self.cx.simulate_keystrokes(key);
                let keystroke = Keystroke::parse(key).unwrap();
                if self.stage.others().len() == 1 {
                    self.cx.simulate_event(KeyUpEvent { keystroke });
                }
            }
            self.stage.settle();
        }

        /// Whether a screen reader calls these tabs chosen.
        fn chosen(&mut self) -> [bool; 3] {
            ["Search", "Library", "Mixes"].map(|name| nodes(self.cx, name)[0]["selected"] == true)
        }

        fn message(&self) -> Option<(String, bool)> {
            self.finder.read_with(self.cx, |finder, _| {
                let message = finder.message();
                message.map(|(words, failed)| (words.to_string(), failed))
            })
        }

        fn said(&self) -> String {
            self.message().map(|message| message.0).unwrap_or_default()
        }

        fn requests(&self) -> Vec<Value> {
            self.stage.fake.requests()
        }
    }

    fn two() -> Value {
        json!([
            {"id": "tone", "title": "tone", "artist": "Ana", "seconds": 61},
            {"id": "mono", "title": "mono"},
        ])
    }

    #[gpui::test]
    fn a_search_finds_songs(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Search, "", cx);
        // Without words there is nothing to look for.
        desk.keys("space enter");
        desk.click("Search");
        assert_eq!((desk.requests(), desk.message()), (vec![], None));
        desk.answer("search", &two());
        desk.write("one two ");
        desk.keys("enter");
        let search = json!({"do": "search", "text": "one two"});
        assert_eq!(desk.requests(), [search]);
        assert_eq!(desk.message(), None);
        assert_eq!(nodes(desk.cx, "Ana - tone").len(), 1);
        assert_eq!(nodes(desk.cx, "mono").len(), 1);
        assert!(!desk.has("Back"));

        desk.click("Add: mono");
        assert_eq!(desk.said(), "Added to the playlist: 1 song");
        assert_eq!(desk.stage.state(), State::Stopped);
        desk.click("Play: Ana - tone");
        assert_eq!(
            (desk.stage.state(), desk.stage.list()),
            (State::Playing, "mono >tone".into())
        );
        desk.click("Add all");
        assert_eq!(desk.stage.list(), "mono >tone tone mono");
        desk.click("Play all");
        assert_eq!(desk.stage.list(), "mono tone tone mono >tone mono");
        assert_eq!(
            desk.message(),
            Some(("Added to the playlist: 2 songs".into(), false))
        );

        desk.answer("search", &json!([]));
        desk.click("Search");
        assert!(!desk.has("Play all") && !desk.has("Play: mono"));
    }

    #[gpui::test]
    fn errors_lead_to_the_settings(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Search, "", cx);
        std::fs::write(desk.stage.fake.path("link.error"), "This link is wrong").unwrap();
        desk.cx.simulate_input("https://youtu.be/1");
        desk.keys("enter");
        assert_eq!(desk.message(), Some(("This link is wrong".into(), true)));
        assert_eq!(nodes(desk.cx, "This link is wrong")[0]["role"], "Status");
        desk.click("Open the settings");
        assert_eq!(desk.stage.others().len(), 2);
        // Another page has another story.
        desk.click("Playlist");
        assert_eq!(desk.message(), None);
        assert!(!desk.has("Open the settings"));
    }

    #[gpui::test]
    fn a_refusal_of_macos_leads_to_its_settings(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Search, "", cx);
        let refusal = format!("macOS does not let it. Turn it on in {FILES_AND_FOLDERS}.");
        std::fs::write(desk.stage.fake.path("search.error"), &refusal).unwrap();
        desk.cx.simulate_input("song");
        desk.keys("enter");
        assert_eq!(desk.message(), Some((refusal, true)));
        assert!(!desk.has("Open the settings"));
        desk.click("Open System Settings");
        let page = desk.cx.opened_url().unwrap();
        assert!(page.ends_with("?Privacy_FilesAndFolders"), "{page}");
        assert_eq!(desk.stage.others().len(), 1);
    }

    fn library(desk: &Desk) {
        desk.answer(
            "folders",
            &json!([
                {"path": "Liked songs", "name": "Liked songs", "kind": "liked"},
                {"path": "Playlists/P", "name": "P", "kind": "playlist"},
                {"path": "Albums/A", "name": "A", "kind": "album"},
            ]),
        );
        desk.answer("songs", &two());
    }

    #[gpui::test]
    fn the_text_can_be_larger(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Search, "", cx);
        desk.answer("search", &two());
        desk.write("one");
        desk.keys("enter");
        let height = |desk: &mut Desk| desk.cx.debug_bounds("Library").unwrap().size.height;
        assert_eq!(height(&mut desk), px(48.));
        for (keys, expected) in [
            ("ctrl-= ctrl-+", 60.),
            ("ctrl--", 54.),
            ("ctrl-= ctrl-0", 48.),
            ("ctrl--", 48.),
        ] {
            desk.keys(keys);
            assert_eq!(height(&mut desk), px(expected), "{keys}");
        }
        for _ in 0..20 {
            desk.keys("ctrl-=");
        }
        assert_eq!(height(&mut desk), px(96.));
        // All of it is still inside.
        let window = desk.cx.update(|window, _| window.viewport_size());
        for name in ["Search", "Library", "Mixes", "Playlist", "Mix: Ana - tone"] {
            let place = desk.cx.debug_bounds(name).unwrap();
            assert!(place.right() <= window.width, "{name}: {place:?}");
        }
        assert_eq!(window, size(px(640.), px(640.)));
        let place = |desk: &mut Desk, name| desk.cx.debug_bounds(name).unwrap();
        // The buttons of a song stay together.
        let buttons = ["Play: Ana - tone", "Mix: Ana - tone"];
        let tops = |desk: &mut Desk| buttons.map(|name| place(desk, name).top());
        let large = tops(&mut desk);
        assert_eq!(large[0], large[1]);
        desk.keys("ctrl-0");
        let normal = tops(&mut desk);
        assert_eq!(normal[0], normal[1]);
    }

    #[gpui::test]
    fn a_small_window_grows_with_its_text(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Time, "tone", cx);
        let fit = |desk: &mut Desk| {
            let wanted = desk.cx.update(|window, _| window.bounds().size);
            desk.cx.simulate_resize(wanted);
            wanted
        };
        desk.keys("ctrl-=");
        assert_eq!(fit(&mut desk), size(px(540.), px(180.)));
        for _ in 0..20 {
            desk.keys("ctrl-=");
        }
        desk.cx.simulate_input("a");
        desk.keys("enter");
        assert!(desk.message().is_some());
        let whole = fit(&mut desk);
        assert_eq!(whole, size(px(960.), px(320.)));
        for name in ["Go", "message"] {
            let place = desk.cx.debug_bounds(name).unwrap();
            let is_inside = place.right() <= whole.width && place.bottom() <= whole.height;
            assert!(is_inside, "{name}: {place:?}");
        }
        // A page with a list scrolls, and the other question needs the same.
        for (page, expected) in [
            (Page::Search, 640.),
            (Page::Preset, 320.),
            (Page::Time, 320.),
        ] {
            desk.stage.perform(Act::Find(page));
            assert_eq!(fit(&mut desk).height, px(expected));
        }
    }

    #[gpui::test]
    fn the_library_has_folders(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Search, "", cx);
        library(&desk);
        assert_eq!(desk.chosen(), [true, false, false]);
        desk.click("Library");
        assert_eq!(desk.chosen(), [false, true, false]);
        assert_eq!(desk.requests(), [json!({"do": "folders", "new": false})]);
        // It is there already.
        desk.click("Search");
        desk.click("Library");
        assert_eq!(desk.requests(), Vec::<Value>::new());
        desk.click("Look for changes");
        assert_eq!(desk.requests(), [json!({"do": "folders", "new": true})]);

        desk.click("Open: A");
        assert_eq!(
            desk.requests(),
            [json!({"do": "songs", "folder": "Albums/A"})]
        );
        assert!(desk.has("Play: mono") && !desk.has("Open: A") && !desk.has("Look for changes"));
        desk.click("Back");
        assert!(desk.has("Open: A") && !desk.has("Back"));

        desk.click("Add: P");
        assert_eq!(
            desk.requests(),
            [json!({"do": "songs", "folder": "Playlists/P"})]
        );
        assert_eq!(
            (desk.stage.state(), desk.stage.list()),
            (State::Stopped, "tone mono".into())
        );
        desk.click("Library");
        let place = desk.cx.debug_bounds("Play: Liked songs");
        desk.click("Play: Liked songs");
        assert_eq!(desk.stage.list(), "tone mono >tone mono");
        assert_eq!(desk.said(), "Added to the playlist: 2 songs");
        // A second click does not hit another folder.
        assert_eq!(desk.cx.debug_bounds("Play: Liked songs"), place);
        desk.answer("songs", &json!([]));
        desk.click("Add: A");
        assert_eq!(desk.said(), "There are no songs here");
        std::fs::write(desk.stage.fake.path("songs.error"), "This folder is gone").unwrap();
        desk.click("Play: A");
        assert_eq!(desk.message(), Some(("This folder is gone".into(), true)));

        // Words lead from here to the search.
        desk.answer("search", &two());
        desk.write("x");
        desk.keys("enter");
        assert!(desk.has("Play all") && !desk.has("Back"));
    }

    #[gpui::test]
    fn the_account_has_mixes(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Search, "", cx);
        library(&desk);
        let mixes = json!([{"path": "/mixes/RD1", "name": "My mix", "kind": "mix"}]);
        desk.answer("mixes", &mixes);
        desk.click("Mixes");
        assert_eq!(desk.chosen(), [false, false, true]);
        assert_eq!(desk.requests(), [json!({"do": "mixes"})]);
        // Both pages keep what they have.
        desk.click("Library");
        assert!(desk.has("Open: A") && !desk.has("Open: My mix"));
        desk.click("Mixes");
        assert!(!desk.has("Open: A") && desk.has("Open: My mix"));
        assert_eq!(desk.requests(), [json!({"do": "folders", "new": false})]);
        desk.click("Look for changes");
        assert_eq!(desk.requests(), [json!({"do": "mixes"})]);

        desk.click("Open: My mix");
        assert_eq!(
            desk.requests(),
            [json!({"do": "songs", "folder": "/mixes/RD1"})]
        );
        assert!(desk.has("Play: mono"));
        desk.click("Back");
        desk.click("Add: My mix");
        assert_eq!(desk.stage.list(), "tone mono");
        // Not everybody has some.
        desk.answer("mixes", &json!([]));
        desk.click("Mixes");
        desk.click("Look for changes");
        let nothing = "YouTube Music has no mixes for you yet".to_owned();
        assert_eq!(desk.message(), Some((nothing, false)));
        assert!(desk.has("message"));
        desk.click("Library");
        assert_eq!(desk.message(), None);
        assert!(!desk.has("message"));
        desk.click("Mixes");
        // Words lead from here to the search too.
        desk.answer("search", &two());
        desk.write("x");
        desk.click("Search");
        assert!(desk.has("Mix: mono") && !desk.has("Back"));
    }

    /// It has other playlists, mixes and likes.
    #[gpui::test]
    fn another_account_has_another_library(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Library, "", cx);
        let change = |desk: &mut Desk| {
            let _earlier = desk.requests();
            desk.stage.browser_change()();
            desk.stage.listen(0.1);
            desk.requests()
        };
        library(&desk);
        desk.click("Look for changes");
        desk.answer("songs", &two());
        desk.click("Open: A");
        assert!(desk.has("Back"));
        let folders = json!([{"path": "/playlists/B", "name": "B", "kind": "playlist"}]);
        desk.answer("folders", &folders);
        assert_eq!(change(&mut desk), [json!({"do": "folders", "new": false})]);
        assert!(desk.has("Open: B") && !desk.has("Back"));
        // The other page asks when someone goes there.
        desk.answer("mixes", &json!([]));
        desk.click("Mixes");
        assert_eq!(desk.requests(), [json!({"do": "mixes"})]);
        assert_eq!(change(&mut desk), [json!({"do": "mixes"})]);
        // What someone found stays.
        desk.answer("search", &two());
        desk.write("x");
        desk.click("Search");
        assert!(change(&mut desk).is_empty());
        assert!(desk.has("Mix: mono"));
    }

    #[gpui::test]
    fn a_found_song_can_come_next_or_begin_a_mix(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Search, "a b", cx);
        desk.answer("search", &two());
        desk.write("one");
        desk.keys("enter");
        desk.stage.perform(Act::Play);
        desk.click("Next: mono");
        assert_eq!(desk.said(), "Comes next: mono");
        assert_eq!(desk.stage.list(), ">a mono b");
        let _earlier = desk.requests();

        desk.answer("mix", &json!([]));
        desk.click("Mix: mono");
        assert_eq!(desk.requests()[0], json!({"do": "mix", "song": "mono"}));
        assert_eq!(desk.said(), "YouTube Music knows no similar songs");
        assert_eq!(desk.stage.list(), ">a mono b");
        desk.answer("mix", &two());
        desk.click("Mix: mono");
        let said = ("Mix of mono".to_owned(), false);
        assert_eq!(desk.message(), Some(said));
        assert_eq!(desk.stage.list(), ">mono tone");
        std::fs::write(desk.stage.fake.path("mix.error"), "No network").unwrap();
        desk.click("Mix: Ana - tone");
        assert_eq!(desk.message(), Some(("No network".into(), true)));
        assert!(desk.has("Open the settings"));
    }

    /// Wants something and closes the window at once. Returns the playlist from then.
    fn leave(
        cx: &TestAppContext,
        want: impl FnOnce(&mut Finder, &Window, &mut Context<Finder>),
    ) -> String {
        let mut desk = Desk::new(Page::Search, "a", cx);
        desk.answer("mix", &two());
        desk.answer("songs", &two());
        desk.cx.update(|window, cx| {
            desk.finder
                .update(cx, |finder, cx| want(finder, window, cx));
            window.remove_window();
        });
        desk.stage.settle();
        assert!(desk.stage.others().is_empty());
        assert_eq!(desk.stage.state(), State::Playing);
        desk.stage.list()
    }

    /// The player has begun already, so it goes on.
    #[gpui::test]
    fn a_mix_comes_without_this_window(cx: &TestAppContext) {
        let mono = || tunes("mono").remove(0);
        let list = leave(cx, |finder, window, cx| finder.mix(mono(), window, cx));
        assert_eq!(list, ">mono tone");
    }

    #[gpui::test]
    fn a_playlist_comes_without_this_window(cx: &TestAppContext) {
        let list = leave(cx, |finder, window, cx| {
            finder.add_folder(liked(), true, window, cx);
        });
        assert_eq!(list, "a >tone mono");
    }

    /// Someone chose other music while the songs of a playlist were on their way.
    #[gpui::test]
    fn a_playlist_can_come_too_late(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Search, "a", cx);
        desk.answer("songs", &two());
        for (act, list) in [
            (Act::Louder(1), "a >tone mono"),
            (Act::Previous, ">a tone mono tone mono"),
        ] {
            desk.stage.update(|player, window, cx| {
                let _said = player.add_folder(liked(), true, cx);
                player.perform(act, window, cx);
            });
            assert_eq!(desk.stage.list(), list);
        }
        std::fs::write(desk.stage.fake.path("songs.error"), "No network").unwrap();
        desk.stage.update(|player, _, cx| {
            let _nobody_hears_it = player.add_folder(liked(), true, cx);
        });
        assert_eq!(desk.stage.words(), "No network");
    }

    /// The player is closing.
    #[gpui::test]
    fn a_wish_can_stay_without_an_answer(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Search, "a", cx);
        let words = "Looking for songs…";
        desk.cx.update(|window, cx| {
            let (tell, answer) = futures::channel::oneshot::channel();
            drop(tell);
            desk.finder.update(cx, |finder, cx| {
                finder.message = Some((words.into(), false));
                finder.wait(answer, window, cx);
            });
        });
        desk.stage.settle();
        assert_eq!(desk.message(), Some((words.into(), false)));
    }

    fn liked() -> Folder {
        Folder {
            path: "Liked songs".into(),
            name: "Liked songs".into(),
            kind: Kind::Liked,
        }
    }

    #[gpui::test]
    fn the_newest_request_counts(cx: &TestAppContext) {
        let desk = Desk::new(Page::Search, "", cx);
        library(&desk);
        desk.cx.update(|window, cx| {
            desk.finder.update(cx, |finder, cx| {
                finder.open(liked(), window, cx);
                assert_eq!(finder.message, Some(("Opening Liked songs…".into(), false)));
                finder.add_folder(liked(), false, window, cx);
                assert_eq!(finder.message, Some(("Adding Liked songs…".into(), false)));
                finder.show(Page::Library, window, cx);
                assert_eq!(finder.message, Some(("Opening the library…".into(), false)));
            });
        });
        desk.cx.run_until_parked();
        let (folders, opened) = desk.finder.read_with(desk.cx, |finder, _| {
            (finder.folders.as_ref().map(Vec::len), finder.opened.clone())
        });
        assert_eq!((folders, opened, desk.message()), (Some(3), None, None));
        // Someone wanted those, and not only to see them.
        assert_eq!(desk.stage.list(), "tone mono");
        // The answer comes when nobody waits for it.
        desk.cx.update(|window, cx| {
            desk.finder
                .update(cx, |finder, cx| finder.load(true, window, cx));
            window.remove_window();
        });
        desk.cx.run_until_parked();
    }

    #[gpui::test]
    fn the_playlist_can_be_searched(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Jump, "tone mono x y", cx);
        assert!(desk.has("Play: x"));
        desk.cx.simulate_input("ON O");
        assert!(desk.has("Play: tone") && desk.has("Play: mono") && !desk.has("Play: x"));
        assert_eq!(nodes(desk.cx, "2. mono").len(), 1);
        desk.click("Play: mono");
        assert_eq!(
            (desk.stage.state(), desk.stage.list()),
            (State::Playing, "tone >mono x y".into())
        );
        assert_eq!(desk.stage.others().len(), 1);
        // The Enter key in the field plays the first one, and that is all.
        desk.write("");
        desk.keys("enter");
        assert_eq!(desk.stage.list(), ">tone mono x y");
        assert_eq!(desk.stage.others().len(), 0);
        let mut desk = Desk::with(desk.stage, Page::Jump);
        desk.cx.simulate_input("unknown");
        desk.keys("enter");
        assert_eq!((desk.stage.others().len(), desk.message()), (1, None));
    }

    #[gpui::test]
    fn a_preset_gets_a_name(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Preset, "tone", cx);
        assert!(!desk.has("Library") && !desk.has("Play: tone"));
        desk.keys("enter");
        assert_eq!(desk.stage.others().len(), 1);
        desk.stage.perform(Act::Level(12));
        desk.cx.simulate_input(" Loud ");
        desk.click("Save");
        assert_eq!(desk.stage.others().len(), 0);
        let presets = desk.stage.read(|player| player.settings.presets.clone());
        assert_eq!(presets["Loud"].bands, [12.; 10]);
    }

    #[gpui::test]
    fn a_time_in_the_song_can_be_written(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Time, "tone", cx);
        assert!(!desk.has("Library") && !desk.has("Play: tone"));
        let failed = |words: &str| Some((words.to_owned(), true));
        desk.cx.simulate_input("0:0");
        desk.keys("backspace enter");
        assert_eq!(desk.message(), failed("Write a time, for example 1:30"));
        // The settings have nothing to do with that.
        assert!(!desk.has("Open the settings"));
        desk.cx.simulate_input("2");
        desk.click("Go");
        assert_eq!(desk.message(), failed("No song plays now"));
        desk.stage.perform(Act::Play);
        desk.write("");
        desk.keys("backspace");
        desk.cx.simulate_input("4");
        desk.keys("enter");
        assert_eq!(desk.message(), failed("The song has only 0:03"));
        desk.keys("backspace");
        desk.cx.simulate_input("2");
        desk.keys("enter");
        assert_eq!(desk.stage.others().len(), 0);
        assert_eq!(
            (desk.stage.state(), desk.stage.seconds()),
            (State::Playing, 2.)
        );
        // The end is a part of the song too.
        desk.stage.perform(Act::Find(Page::Time));
        desk.stage.other().simulate_input("3");
        desk.stage.other().simulate_keystrokes("enter");
        assert_eq!(desk.stage.others().len(), 0);
    }

    #[gpui::test]
    fn the_button_of_the_frame_leaves_the_keyboard(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Search, "", cx);
        focus_the_frame(desk.cx);
        assert!((0..5).any(|_| {
            desk.keys("tab");
            desk.is_writing()
        }));
        focus_the_frame(desk.cx);
        desk.keys("escape");
        assert_eq!(desk.stage.others().len(), 0);
    }

    #[gpui::test]
    fn the_keyboard_is_enough(cx: &TestAppContext) {
        let mut desk = Desk::new(Page::Jump, "tone mono", cx);
        // From the field to the button, and to the first song.
        desk.keys("tab tab enter");
        assert_eq!(desk.stage.list(), ">tone mono");
        assert!(!desk.is_writing());
        desk.keys("shift-tab shift-tab");
        assert!(desk.is_writing());
        desk.cx.simulate_input("mono");
        desk.keys("enter");
        assert_eq!(desk.stage.list(), "tone >mono");
        for keys in ["escape", "ctrl-w"] {
            desk = Desk::with(desk.stage, Page::Search);
            desk.keys("ctrl-q");
            assert_eq!(desk.stage.others().len(), 1);
            desk.keys(keys);
            assert_eq!(desk.stage.others().len(), 0);
        }
    }
}
