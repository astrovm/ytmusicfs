//! The pages of the window, and what their buttons do.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Duration;

use gpui::accesskit::Live;
use gpui::{
    App, AppContext as _, AsyncApp, Bounds, ClipboardItem, Context, Entity, FocusHandle,
    FontWeight, KeyBinding, PathPromptOptions, Pixels, Role, ScrollHandle, SharedString, Stateful,
    Task, WeakEntity, Window, actions, div, prelude::*, px, relative, rems,
};

use crate::backend::{Backend, Change, Question, Repair, Report};
use crate::desktop;
use crate::frame;
use crate::player::Player;
use crate::player::controls::Act;
use crate::player::menu::Card;
use crate::theme::Theme;
use crate::widgets::{
    FindFocus, Press, SPACE, Scroll, TextSize, announced, button, card, choice, row,
    settings_button, switch, text,
};

actions!(
    ytmusicfs,
    [
        FocusNext,
        FocusPrevious,
        LargerText,
        SmallerText,
        UsualText,
        Close,
        Quit
    ]
);

/// How often the window asks for the status, which other programs can change.
const POLL: Duration = Duration::from_secs(4);
/// How many log lines are shown.
const LOG_LINES: &str = "300";
/// Text sizes, from the usual one to twice that.
/// What stays visible around a control with the keyboard.
const MARGIN: Pixels = px(8.);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Page {
    Player,
    Folder,
    Cache,
    Logs,
}

const PAGES: [(Page, &str); 4] = [
    (Page::Player, "Player"),
    (Page::Folder, "Folder"),
    (Page::Cache, "Cache"),
    (Page::Logs, "Logs"),
];

/// How long the file manager may take to say that it cannot open a folder.
const OPEN_PATIENCE: Duration = Duration::from_secs(3);

/// Something that takes a while. Only one runs at a time.
#[derive(Clone, Debug)]
struct Job {
    name: SharedString,
    /// The last thing it said.
    detail: SharedString,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Notice {
    text: SharedString,
    failed: bool,
}

pub struct Panel {
    backend: Backend,
    player: Entity<Player>,
    /// What can be chosen for the player.
    choices: Vec<Card>,
    report: Option<Report>,
    page: Page,
    job: Option<Job>,
    notice: Option<Notice>,
    /// Why the last status could not be read.
    unknown: Option<SharedString>,
    /// The user wants to delete the cache, and has not confirmed it yet.
    confirms_clear: bool,
    /// How often the cache was changed.
    changes: u32,
    /// A repair that waits for an answer.
    repair: Option<Question>,
    logs: SharedString,
    scroll: ScrollHandle,
    /// Has the focus when no control has it, so that the keyboard shortcuts work.
    focus: FocusHandle,
    text_size: TextSize,
    /// Asks for the status until the window closes.
    _poll: Task<anyhow::Result<()>>,
}

/// The keys mean something else in the other windows.
pub const CONTEXT: Option<&str> = Some("Panel");

/// Makes the keyboard shortcuts work.
pub fn setup(cx: &mut App) {
    cx.bind_keys([
        KeyBinding::new("tab", FocusNext, CONTEXT),
        KeyBinding::new("shift-tab", FocusPrevious, CONTEXT),
        KeyBinding::new("up", Scroll(-0.1), CONTEXT),
        KeyBinding::new("down", Scroll(0.1), CONTEXT),
        KeyBinding::new("pageup", Scroll(-0.9), CONTEXT),
        KeyBinding::new("pagedown", Scroll(0.9), CONTEXT),
        KeyBinding::new("home", Scroll(f32::NEG_INFINITY), CONTEXT),
        KeyBinding::new("end", Scroll(f32::INFINITY), CONTEXT),
        KeyBinding::new("ctrl-=", LargerText, CONTEXT),
        KeyBinding::new("ctrl-+", LargerText, CONTEXT),
        KeyBinding::new("ctrl--", SmallerText, CONTEXT),
        KeyBinding::new("ctrl-0", UsualText, CONTEXT),
        KeyBinding::new("ctrl-q", Quit, CONTEXT),
        KeyBinding::new("ctrl-w", Close, CONTEXT),
    ]);
    cx.on_action(|_: &Quit, cx| cx.quit());
}

/// The arguments of a command.
fn words(words: &[&str]) -> Vec<OsString> {
    words.iter().map(OsString::from).collect()
}

/// A size as file managers show it.
fn size(bytes: u64) -> String {
    let mut size = bytes;
    let mut rest = 0;
    let mut unit = "bytes";
    for larger in ["KB", "MB", "GB", "TB"] {
        if size < 1000 {
            break;
        }
        (size, rest) = (size / 1000, size % 1000 / 100);
        unit = larger;
    }
    if unit == "bytes" {
        format!("{size} {unit}")
    } else {
        format!("{size}.{rest} {unit}")
    }
}

fn songs(count: usize) -> String {
    match count {
        1 => "1 song".to_owned(),
        count => format!("{count} songs"),
    }
}

/// Moves the keyboard to the next or previous control, and shows it.
fn move_focus(forward: bool, window: &mut Window, cx: &mut App) {
    if forward {
        window.focus_next(cx);
    } else {
        window.focus_prev(cx);
    }
    window.dispatch_action(Box::<FindFocus>::default(), cx);
}

/// How far the page has to move to show a control. The top of a large one matters most.
fn distance(page: Bounds<Pixels>, control: Bounds<Pixels>) -> Pixels {
    let to_top = page.top() + MARGIN - control.top();
    let to_bottom = page.bottom() - MARGIN - control.bottom();
    to_top.max(px(0.)) + to_bottom.min(px(0.)).max(to_top.min(px(0.)))
}

/// A mount hides what is in its folder, so one with files in it gets a new folder inside.
fn folder_for(chosen: &Path) -> PathBuf {
    let is_empty = std::fs::read_dir(chosen).is_ok_and(|mut files| files.next().is_none());
    if is_empty {
        chosen.to_owned()
    } else {
        chosen.join("ytmusic")
    }
}

impl Report {
    fn browser(&self) -> Option<&str> {
        let first = self.browsers.first().map(|browser| browser.value.as_str());
        self.browser.as_deref().or(first)
    }

    fn folder(&self) -> &Path {
        self.mount_point
            .as_deref()
            .unwrap_or(&self.default_mount_point)
    }

    /// The browsers to choose from, with their names. A saved one that was not found stays.
    fn choices(&self) -> Vec<(String, String)> {
        let found = self.browsers.iter();
        let mut choices: Vec<_> = found
            .map(|browser| (browser.label.clone(), browser.value.clone()))
            .collect();
        if let Some(saved) = &self.browser
            && !choices.iter().any(|(_, value)| value == saved)
        {
            choices.push((saved.clone(), saved.clone()));
        }
        choices
    }

    const fn has_tools(&self) -> bool {
        self.checks.yt_dlp && self.checks.js_runtime
    }

    fn can_mount(&self) -> bool {
        let can_read = self.browser().is_some() && self.browser_problem.is_none();
        self.checks.fusermount && self.has_tools() && can_read
    }
}

impl Panel {
    pub fn new(
        backend: Backend,
        player: Entity<Player>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let focus = cx.focus_handle();
        window.focus(&focus, cx);
        // A control that is gone or disabled takes the focus with it.
        cx.on_focus_lost(window, |this, window, cx| window.focus(&this.focus, cx))
            .detach();
        // The desktop can switch between light and dark.
        cx.observe_window_appearance(window, |_, _, cx| cx.notify())
            .detach();
        // The dialog that asks for a folder takes the keyboard.
        cx.observe_window_activation(window, |_, _, _| desktop::follow())
            .detach();
        player.update(cx, |player, _| player.look_for_skins());
        // It changes all the time while it plays, and its choices almost never.
        cx.observe(&player, |this, player, cx| {
            let choices = player.read(cx).cards(cx);
            if this.choices != choices {
                this.choices = choices;
                cx.notify();
            }
        })
        .detach();
        let poll = cx.spawn(async move |this, cx| Self::poll(this, cx).await);
        Self {
            backend,
            choices: player.read(cx).cards(cx),
            player,
            report: None,
            page: Page::Player,
            job: None,
            notice: None,
            unknown: None,
            confirms_clear: false,
            changes: 0,
            repair: None,
            logs: SharedString::default(),
            scroll: ScrollHandle::new(),
            focus,
            text_size: TextSize::USUAL,
            _poll: poll,
        }
    }

    /// Shows what other programs change, until the window is gone.
    async fn poll(this: WeakEntity<Self>, cx: &mut AsyncApp) -> anyhow::Result<()> {
        let mut first = true;
        loop {
            let report = this.update(cx, |this, cx| this.fetch_report(cx))?.await;
            this.update(cx, |this, cx| {
                this.show_report(report, cx);
                if first {
                    this.fix_service(cx);
                }
            })?;
            first = false;
            cx.background_executor().timer(POLL).await;
        }
    }

    /// True once the window shows the state of this computer.
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        self.report.is_some()
    }

    /// What the player gets from the settings: the browser, whether the tools are there, and how
    /// often the cache was changed.
    #[must_use]
    pub fn sources(&self) -> Option<(Option<String>, bool, u32)> {
        let report = self.report.as_ref()?;
        Some((report.browser.clone(), report.has_tools(), self.changes))
    }

    fn is_mounted(&self) -> bool {
        let mount = |report: &Report| report.active_mount.is_some();
        self.report.as_ref().is_some_and(mount)
    }

    fn fetch_report(&self, cx: &App) -> Task<Result<Report, String>> {
        let backend = self.backend.clone();
        cx.background_spawn(async move { backend.report() })
    }

    fn show_report(&mut self, report: Result<Report, String>, cx: &mut Context<Self>) {
        let (report, unknown) = match report {
            Ok(report) => (Some(report), None),
            Err(error) => (self.report.clone(), Some(error.into())),
        };
        if (&report, &unknown) != (&self.report, &self.unknown) {
            (self.report, self.unknown) = (report, unknown);
            cx.notify();
        }
    }

    fn fail(&mut self, error: String) {
        let explains = [Page::Player, Page::Folder].contains(&self.page);
        let report = self.report.as_ref().filter(|_| explains);
        let problem = report.and_then(|report| report.browser_problem.as_ref());
        // These pages explain it already, until someone solves it.
        let is_new = problem.is_none_or(|problem| !error.contains(problem));
        self.notice = is_new.then(|| Notice {
            text: error.into(),
            failed: true,
        });
    }

    fn say(&mut self, words: impl Into<SharedString>) {
        self.notice = Some(Notice {
            text: words.into(),
            failed: false,
        });
    }

    /// Does something slow in the background, then shows the new status and what came out.
    fn start<T: Send + 'static>(
        &mut self,
        name: impl Into<SharedString>,
        cx: &mut Context<Self>,
        work: impl FnOnce(&Backend, &dyn Fn(String)) -> Result<T, String> + Send + 'static,
        then: impl FnOnce(&mut Self, T) + 'static,
    ) {
        let name = name.into();
        self.job = Some(Job {
            name: name.clone(),
            detail: SharedString::default(),
        });
        self.notice = None;
        self.confirms_clear = false;
        cx.notify();
        let backend = self.backend.clone();
        let (said, lines) = async_channel::unbounded();
        let result = cx.background_spawn(async move {
            // Nobody listens when the window is gone.
            work(&backend, &|line| drop(said.try_send(line)))
        });
        cx.spawn(async move |this, cx| {
            while let Ok(line) = lines.recv().await {
                this.update(cx, |this, cx| {
                    this.job = Some(Job {
                        name: name.clone(),
                        detail: line.into(),
                    });
                    cx.notify();
                })?;
            }
            let result = result.await;
            let report = this.update(cx, |this, cx| this.fetch_report(cx))?.await;
            this.update(cx, |this, cx| {
                this.job = None;
                this.show_report(report, cx);
                match result {
                    Ok(value) => then(this, value),
                    Err(error) => this.fail(error),
                }
                cx.notify();
            })
        })
        .detach();
    }

    /// Runs commands one after another, until one fails.
    fn run(
        &mut self,
        name: &'static str,
        commands: Vec<Vec<OsString>>,
        done: Option<&'static str>,
        cx: &mut Context<Self>,
    ) {
        let work = move |backend: &Backend, tell: &dyn Fn(String)| {
            commands
                .iter()
                .try_for_each(|arguments| backend.run(arguments, tell))
        };
        self.start(name, cx, work, move |this, ()| {
            if let Some(done) = done {
                this.say(done);
            }
        });
    }

    fn mount(&mut self, cx: &mut Context<Self>) {
        let Some(report) = &self.report else { return };
        let mut arguments = words(&["mount", "--mount-point"]);
        arguments.push(report.folder().into());
        arguments.push("--browser".into());
        arguments.push(report.browser().unwrap_or_default().into());
        self.run("Mounting", vec![arguments], None, cx);
    }

    fn unmount(&mut self, cx: &mut Context<Self>) {
        self.run("Unmounting", vec![words(&["unmount"])], None, cx);
    }

    fn open_folder(&mut self, folder: PathBuf, cx: &mut Context<Self>) {
        let open =
            move |backend: &Backend, _: &dyn Fn(String)| backend.open(&folder, OPEN_PATIENCE);
        self.start("Opening the folder", cx, open, |_, ()| {});
    }

    fn download_tools(&mut self, cx: &mut Context<Self>) {
        let done = Some("yt-dlp and Deno are ready.");
        self.run("Downloading", vec![words(&["setup"])], done, cx);
    }

    fn save(key: &str, value: impl Into<OsString>) -> Vec<OsString> {
        let mut arguments = words(&["config", "set", key]);
        arguments.push(value.into());
        arguments
    }

    fn choose_browser(&mut self, browser: String, cx: &mut Context<Self>) {
        let command = Self::save("browser", browser);
        self.run("Saving", vec![command], None, cx);
    }

    fn choose_folder(&mut self, cx: &mut Context<Self>) {
        let folders = cx.prompt_for_paths(PathPromptOptions {
            files: false,
            directories: true,
            multiple: false,
            prompt: Some("Use this folder".into()),
        });
        cx.spawn(async move |this, cx| {
            let chosen = folders.await.map_err(Into::into).flatten();
            this.update(cx, |this, cx| this.use_folder(chosen, cx))
        })
        .detach();
    }

    /// Saves the folder that was chosen, if there is one.
    fn use_folder(&mut self, chosen: anyhow::Result<Option<Vec<PathBuf>>>, cx: &mut Context<Self>) {
        let is_in_use = self.job.is_some() || self.is_mounted();
        match chosen.map(|folders| folders.unwrap_or_default().pop()) {
            // The dialog was still open while something else began.
            Ok(Some(_)) if is_in_use => {
                self.fail("The folder did not change, because the old one is in use.".into());
                cx.notify();
            }
            Ok(Some(folder)) => {
                let command = Self::save("mount-point", folder_for(&folder));
                self.run("Saving", vec![command], None, cx);
            }
            Ok(None) => {}
            Err(error) => {
                self.fail(format!("Could not ask for a folder: {error:#}"));
                cx.notify();
            }
        }
    }

    fn start_at_login(&mut self, yes: bool, cx: &mut Context<Self>) {
        let Some(report) = &self.report else { return };
        let commands = if yes {
            // The service uses what is saved.
            vec![
                Self::save("browser", report.browser().unwrap_or_default()),
                Self::save("mount-point", report.folder()),
                words(&["service", "install"]),
            ]
        } else {
            vec![words(&["service", "uninstall"])]
        };
        self.run("Saving", commands, None, cx);
    }

    /// Corrects a service whose program has moved, such as a renamed AppImage.
    fn fix_service(&mut self, cx: &mut Context<Self>) {
        let service = self.report.as_ref().map(|report| &report.service);
        if service.is_some_and(|service| service.enabled && service.broken) {
            self.start_at_login(true, cx);
        }
    }

    pub(crate) fn refresh_lists(&mut self, cx: &mut Context<Self>) {
        let done = "YTMusicFS gets your lists from YouTube Music again.";
        self.change_cache("Refreshing", "refresh", done, cx);
    }

    fn change_cache(
        &mut self,
        name: &'static str,
        action: &'static str,
        done: &'static str,
        cx: &mut Context<Self>,
    ) {
        let work = move |backend: &Backend, tell: &dyn Fn(String)| {
            backend.run(&words(&["cache", action]), tell)
        };
        self.start(name, cx, work, move |this, ()| {
            this.changes += 1;
            this.say(done);
        });
    }

    pub(crate) fn clear_cache(&mut self, cx: &mut Context<Self>) {
        // A mount deletes its cache itself, and looks for this request every 5 seconds.
        let done = if self.is_mounted() {
            "The songs will be gone in a few seconds."
        } else {
            "The songs are gone."
        };
        self.change_cache("Deleting", "clear", done, cx);
    }

    fn find_dead_songs(&mut self, cx: &mut Context<Self>) {
        let find = |backend: &Backend, _: &dyn Fn(String)| backend.repair();
        self.start(
            "Checking your liked songs",
            cx,
            find,
            |this, repair| match repair {
                // It only checks songs that did not play.
                Repair::Done(result) if result.starts_with("checked 0") => {
                    this.say(
                        "YTMusicFS knows of no broken liked songs. It notices one when it cannot play it.",
                    );
                }
                Repair::Done(result) => this.say(format!("Nothing to change now: {result}")),
                Repair::Asks(question) => this.repair = Some(question),
            },
        );
    }

    fn answer_repair(&mut self, yes: bool, cx: &mut Context<Self>) {
        let Some(question) = self.repair.take() else {
            return;
        };
        let name = if yes { "Repairing" } else { "Cancelling" };
        let answer = move |_: &Backend, _: &dyn Fn(String)| question.answer(yes);
        self.start(name, cx, answer, move |this, result| {
            if yes {
                this.say(format!("Liked songs: {result}"));
            }
        });
    }

    fn show_page(&mut self, page: Page, cx: &mut Context<Self>) {
        self.page = page;
        self.confirms_clear = false;
        self.scroll.set_offset(gpui::Point::default());
        if page == Page::Logs {
            self.fetch_logs(cx);
        }
        cx.notify();
    }

    fn fetch_logs(&self, cx: &mut Context<Self>) {
        let backend = self.backend.clone();
        let logs =
            cx.background_spawn(async move { backend.output(&["logs", "--tail", LOG_LINES]) });
        cx.spawn(async move |this, cx| {
            let logs = logs.await.unwrap_or_else(|error| error);
            this.update(cx, |this, cx| {
                this.logs = logs.trim_end().to_owned().into();
                this.scroll.scroll_to_bottom();
                cx.notify();
            })
        })
        .detach();
    }

    fn copy(&mut self, words: impl Into<String>, cx: &mut Context<Self>) {
        cx.write_to_clipboard(ClipboardItem::new_string(words.into()));
        self.say("Copied.");
        cx.notify();
    }

    fn resize_text(&mut self, size: TextSize, cx: &mut Context<Self>) {
        self.text_size = size;
        cx.notify();
    }

    /// Scrolls to the control that has the keyboard.
    fn reveal(&mut self, find: &FindFocus, cx: &mut Context<Self>) {
        self.scroll_by(-distance(self.scroll.bounds(), find.place.get()), cx);
    }

    /// Moves down the page, or up when it is negative.
    fn scroll_by(&mut self, distance: Pixels, cx: &mut Context<Self>) {
        let mut offset = self.scroll.offset();
        offset.y = (offset.y - distance).clamp(-self.scroll.max_offset().y, px(0.));
        self.scroll.set_offset(offset);
        cx.notify();
    }

    /// What a control does. It does nothing while something runs, or without a `reason` to.
    fn press(
        &self,
        reason: bool,
        cx: &Context<Self>,
        action: impl Fn(&mut Self, &mut Context<Self>) + 'static,
    ) -> Option<Press> {
        let press = cx.listener(move |this, _, _, cx| action(this, cx));
        (reason && self.job.is_none()).then(|| Box::new(press) as Press)
    }
}

impl Panel {
    fn tabs(&self, theme: Theme, cx: &Context<Self>) -> impl IntoElement {
        let tabs = PAGES.map(|(page, name)| {
            // Pages can change while something runs.
            let show = cx.listener(move |this, _, _, cx| this.show_page(page, cx));
            let chosen = self.page == page;
            let tab = choice(name, name, Role::Tab, chosen, theme, Some(Box::new(show)));
            tab.flex_auto().px_2()
        });
        div()
            .id("pages")
            .role(Role::TabList)
            .aria_label("Pages")
            .flex()
            .flex_wrap()
            .flex_none()
            .gap_2()
            .px(SPACE)
            .pt(SPACE)
            .children(tabs)
    }

    /// What went wrong, or the news about what was asked last.
    fn notice(&self, theme: Theme, cx: &Context<Self>) -> Option<Stateful<gpui::Div>> {
        let unknown = self.unknown.clone().map(|error| (error, true, false));
        let notice = self.notice.clone();
        let notice = notice.map(|notice| (notice.text, notice.failed, true));
        // The page of the folder has its own place for this.
        let job = self.job.as_ref().filter(|_| self.page != Page::Folder);
        let job = job.map(|job| (format!("{}…", job.name).into(), false, false));
        let (words, failed, can_dismiss) = notice.or(job).or(unknown)?;
        let (role, live, color) = if failed {
            (Role::Alert, Live::Assertive, theme.bad)
        } else {
            (Role::Status, Live::Polite, theme.good)
        };
        let dismiss = cx.listener(|this, _, _, cx| {
            this.notice = None;
            cx.notify();
        });
        let words_box = div()
            .id("notice")
            .role(role)
            .aria_label(words.clone())
            .flex_1()
            .min_w_0()
            .text_color(color)
            .child(words.clone());
        let help = settings_button(&words, theme);
        let words = announced(words_box, live);
        let bar = div()
            .id("notice-bar")
            .flex()
            .flex_none()
            .items_center()
            .gap_3()
            .max_h(relative(0.5))
            .overflow_y_scroll()
            .mx(SPACE)
            .mb(SPACE)
            .p_3()
            .rounded_xl()
            .bg(theme.card)
            .border_1()
            .border_color(color)
            .child(words)
            .children(help);
        Some(bar.when(can_dismiss, |bar| {
            let dismiss = Some(Box::new(dismiss) as Press);
            bar.child(button("dismiss", "Dismiss", false, theme, dismiss))
        }))
    }

    /// Whether the music is there, and the buttons for it.
    fn mount_card(&self, report: &Report, theme: Theme, cx: &Context<Self>) -> Stateful<gpui::Div> {
        let (color, state) = match (&self.job, &report.active_mount) {
            (Some(job), _) => (theme.accent, format!("{}…", job.name)),
            (None, Some(_)) => (theme.good, "Mounted".to_owned()),
            (None, None) => (theme.muted, "Not mounted".to_owned()),
        };
        let detail = match (&self.job, &report.active_mount) {
            (Some(job), _) => job.detail.clone(),
            (None, Some(folder)) => folder.display().to_string().into(),
            (None, None) => "Your YouTube Music library becomes a folder when you mount it.".into(),
        };
        let buttons = if let Some(folder) = &report.active_mount {
            let folder = folder.clone();
            let open = self.press(true, cx, move |this, cx| {
                this.open_folder(folder.clone(), cx);
            });
            let unmount = self.press(true, cx, Self::unmount);
            row([
                button("open", "Open folder", true, theme, open).into_any_element(),
                button("unmount", "Unmount", false, theme, unmount).into_any_element(),
            ])
        } else {
            let mount = self.press(report.can_mount(), cx, Self::mount);
            row([button("mount", "Mount", true, theme, mount).into_any_element()])
        };
        let dot = div().size_3().flex_none().rounded_full().bg(color);
        let state = div()
            .id("state")
            .role(Role::Status)
            .aria_label(state.clone())
            .text_xl()
            .font_weight(FontWeight::SEMIBOLD)
            .child(state);
        let state = announced(state, Live::Polite);
        card("mount-card", "Music folder", theme)
            .child(div().flex().items_center().gap_3().child(dot).child(state))
            .child(div().text_color(theme.muted).child(text("detail", detail)))
            .child(buttons)
    }

    /// What is missing before the first mount, or before the player can play.
    fn setup_card(
        &self,
        report: &Report,
        theme: Theme,
        cx: &Context<Self>,
    ) -> Option<Stateful<gpui::Div>> {
        let is_folder = self.page == Page::Folder;
        let mut problems = Vec::new();
        if !report.has_tools() {
            let download = self.press(true, cx, Self::download_tools);
            problems.push(
                problem("YTMusicFS needs yt-dlp and Deno to read songs from YouTube Music. They stay in your home folder.")
                    .child(row([
                        button("download", "Download (85 MB)", true, theme, download).into_any_element(),
                    ])),
            );
        }
        if is_folder && !report.checks.fusermount {
            let missing = problem(desktop::NO_FOLDER);
            problems.push(match &report.fuse_install_command {
                Some(command) => {
                    let copied = command.clone();
                    let copy = self.press(true, cx, move |this, cx| this.copy(copied.clone(), cx));
                    missing
                        .child(text("run", "Run this in a terminal:"))
                        .child(
                            div()
                                .p_3()
                                .rounded_lg()
                                .bg(theme.background)
                                .font_family("monospace")
                                .child(text("command", command.clone())),
                        )
                        .child(row([
                            button("copy", "Copy command", false, theme, copy).into_any_element()
                        ]))
                }
                None => missing.child(text("run", desktop::GET_FOLDER)),
            });
        }
        if let Some(words) = &report.browser_problem {
            problems.push(solvable(words, theme));
        }
        if report.browser().is_none() {
            problems.push(problem(
                "No browser was found. Install Firefox, Chrome, Brave or another browser, and log in to YouTube Music with it.",
            ));
        }
        if is_folder && !report.checks.cache_writable {
            problems.push(problem(
                "YTMusicFS cannot write to its cache folder, ~/.cache/ytmusicfs.",
            ));
        }
        let name = match &report.mount_point {
            _ if !is_folder => "Before you can play music",
            Some(_) => "Before the next mount",
            None => "Before the first mount",
        };
        (!problems.is_empty()).then(|| card("setup-card", name, theme).children(problems))
    }

    /// The browser with the account, for the music folder and for the player.
    fn browsers(
        &self,
        report: &Report,
        theme: Theme,
        cx: &Context<Self>,
    ) -> Option<impl IntoElement> {
        report.browser()?;
        let can_change = report.active_mount.is_none();
        let browsers = report.choices().into_iter().map(|(name, value)| {
            let chosen = report.browser() == Some(value.as_str());
            let id = SharedString::from(value.clone());
            let choose = self.press(can_change, cx, move |this, cx| {
                this.choose_browser(value.clone(), cx);
            });
            choice(id, &name, Role::RadioButton, chosen, theme, choose).into_any_element()
        });
        let browsers = row(browsers)
            .id("browsers")
            .role(Role::RadioGroup)
            .aria_label("Browser");
        let hint = if can_change {
            "The browser where you are logged in to YouTube Music."
        } else {
            "Unmount to change the browser or the folder."
        };
        let hint = div().text_color(theme.muted).child(text("hint", hint));
        Some(div().flex().flex_col().gap_3().child(browsers).child(hint))
    }

    fn browser_card(
        &self,
        report: &Report,
        theme: Theme,
        cx: &Context<Self>,
    ) -> Option<Stateful<gpui::Div>> {
        let browsers = self.browsers(report, theme, cx)?;
        Some(card("browser-card", "Browser", theme).child(browsers))
    }

    fn settings_card(
        &self,
        report: &Report,
        theme: Theme,
        cx: &Context<Self>,
    ) -> Stateful<gpui::Div> {
        let can_change = report.active_mount.is_none();
        let change = self.press(can_change, cx, Self::choose_folder);
        let folder = div()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_3()
            .child(
                div()
                    .flex_grow(1.)
                    .flex_basis(rems(12.))
                    .min_w_0()
                    .child(text("folder", report.folder().display().to_string())),
            )
            .child(button("change", "Change folder", false, theme, change));
        let enabled = report.service.enabled;
        let can_start = report.service.available && (enabled || report.can_mount());
        let toggle = self.press(can_start, cx, move |this, cx| {
            this.start_at_login(!enabled, cx);
        });
        card("settings-card", "Settings", theme)
            .children(self.browsers(report, theme, cx))
            .child(folder)
            .child(switch("login", "Mount at login", enabled, theme, toggle))
    }

    fn cache_card(&self, report: &Report, theme: Theme, cx: &Context<Self>) -> Stateful<gpui::Div> {
        let cache = &report.cache;
        let saved = format!("{}, {}", songs(cache.songs), size(cache.bytes));
        let about = "Songs you have played stay on this computer, so they start faster and need no connection.";
        let refresh = self.press(true, cx, Self::refresh_lists);
        let buttons = if self.confirms_clear {
            let clear = self.press(true, cx, Self::clear_cache);
            let keep = self.press(true, cx, |this, cx| {
                this.confirms_clear = false;
                cx.notify();
            });
            div()
                .flex()
                .flex_col()
                .gap_3()
                .child(text(
                    "confirm",
                    format!(
                        "Delete {} from this computer? Your YouTube Music account does not change.",
                        songs(cache.songs)
                    ),
                ))
                .child(row([
                    button("clear-now", "Delete", true, theme, clear).into_any_element(),
                    button("keep", "Keep", false, theme, keep).into_any_element(),
                ]))
        } else {
            let ask = self.press(true, cx, |this, cx| {
                this.confirms_clear = true;
                cx.notify();
            });
            row([
                button("refresh", "Refresh lists", false, theme, refresh).into_any_element(),
                button("clear", "Delete cache…", false, theme, ask).into_any_element(),
            ])
        };
        card("cache-card", "Songs on this computer", theme)
            .child(div().text_xl().child(text("saved", saved)))
            .child(div().text_color(theme.muted).child(text("about", about)))
            .child(buttons)
    }

    fn repair_card(
        &self,
        report: &Report,
        theme: Theme,
        cx: &Context<Self>,
    ) -> Stateful<gpui::Div> {
        let card = card("repair-card", "Repair liked songs", theme);
        let Some(question) = &self.repair else {
            // The login comes from the browser of the last mount.
            let can_find = report.browser.is_some() && report.has_tools();
            let find = self.press(can_find, cx, Self::find_dead_songs);
            return card
                .child(div().text_color(theme.muted).child(text(
                    "about-repair",
                    "YouTube Music sometimes removes a song. YTMusicFS can look for another version, and shows you the changes before it touches your account.",
                )))
                .when(!can_find, |card| {
                    card.child(text("first", "Mount your music folder once first."))
                })
                .child(row([
                    button("find", "Check liked songs", false, theme, find).into_any_element(),
                ]));
        };
        let apply = self.press(true, cx, |this, cx| this.answer_repair(true, cx));
        let cancel = self.press(true, cx, |this, cx| this.answer_repair(false, cx));
        card.child(text(
            "plan",
            "These changes are for your YouTube Music account:",
        ))
        .children(question.changes.iter().enumerate().map(planned))
        .child(row([
            button("apply", "Apply changes", true, theme, apply).into_any_element(),
            button("cancel", "Cancel", false, theme, cancel).into_any_element(),
        ]))
    }

    fn logs_card(&self, theme: Theme, cx: &Context<Self>) -> Stateful<gpui::Div> {
        let shown = if self.logs.is_empty() {
            "Nothing yet.".into()
        } else {
            self.logs.clone()
        };
        let logs = self.logs.clone();
        let copy = self.press(!logs.is_empty(), cx, move |this, cx| {
            this.copy(logs.to_string(), cx);
        });
        let refresh = self.press(true, cx, |this, cx| this.fetch_logs(cx));
        let version = self.report.as_ref().map(|report| &report.version);
        card("logs-card", "What YTMusicFS did", theme)
            .child(
                div()
                    .font_family("monospace")
                    .text_sm()
                    .child(text("logs", shown)),
            )
            .child(row([
                button("copy-logs", "Copy", false, theme, copy).into_any_element(),
                button("refresh-logs", "Refresh", false, theme, refresh).into_any_element(),
            ]))
            .children(version.map(|version| {
                div()
                    .text_color(theme.muted)
                    .child(text("version", format!("Version {version}")))
            }))
    }

    /// How the player looks. Its menus have the same choices.
    fn choice_card(&self, choices: &Card, theme: Theme, cx: &Context<Self>) -> Stateful<gpui::Div> {
        let groups = choices.groups.iter().enumerate();
        let mut number = 0_usize;
        let groups = groups.map(|(index, (title, items))| {
            let (mut switches, mut chips, mut buttons) = (Vec::new(), Vec::new(), Vec::new());
            for item in items {
                let act = item.act.clone();
                let press = cx.listener(move |this, _, _, cx| {
                    Player::ask(&this.player, act.clone(), cx);
                });
                let press = Some(Box::new(press) as Press);
                // Two skins can have the same name.
                number += 1;
                let (id, name) = ((choices.title, number), item.name.clone());
                if item.act.is_choice() {
                    let name = match &item.act {
                        Act::GetSkin(_) => format!("{name} (download)").into(),
                        _ => name,
                    };
                    let is_on = item.is_on == Some(true);
                    let chip = choice(id, &name, Role::RadioButton, is_on, theme, press);
                    chips.push(chip.into_any_element());
                } else if let Some(is_on) = item.is_on {
                    switches.push(switch(id, name, is_on, theme, press));
                } else {
                    buttons.push(button(id, name, false, theme, press).into_any_element());
                }
            }
            let name = if title.is_empty() {
                choices.title
            } else {
                title
            };
            let chips = (!chips.is_empty()).then(|| {
                row(chips)
                    .id("choices")
                    .role(Role::RadioGroup)
                    .aria_label(name)
            });
            let buttons = (!buttons.is_empty()).then(|| row(buttons));
            let title = (!title.is_empty())
                .then(|| div().text_color(theme.muted).child(text("group", *title)));
            div()
                .id(index)
                .flex()
                .flex_col()
                .gap_2()
                .children(title)
                .children(switches)
                .children(chips)
                .children(buttons)
        });
        card(choices.title, choices.title, theme).children(groups)
    }

    fn page(&self, theme: Theme, cx: &Context<Self>) -> Vec<Stateful<gpui::Div>> {
        let report = self.report.as_ref();
        if self.page == Page::Player {
            let choices = self.choices.iter();
            let setup = report.and_then(|report| self.setup_card(report, theme, cx));
            let browser = report.and_then(|report| self.browser_card(report, theme, cx));
            return setup
                .into_iter()
                .chain(choices.map(|choices| self.choice_card(choices, theme, cx)))
                .chain(browser)
                .collect();
        }
        let Some(report) = report else {
            return vec![card("loading", "Looking at this computer…", theme)];
        };
        match self.page {
            Page::Player | Page::Folder => [
                Some(self.mount_card(report, theme, cx)),
                self.setup_card(report, theme, cx),
                login_card(report, theme),
                Some(self.settings_card(report, theme, cx)),
            ]
            .into_iter()
            .flatten()
            .collect(),
            Page::Cache => vec![
                self.cache_card(report, theme, cx),
                self.repair_card(report, theme, cx),
            ],
            Page::Logs => vec![self.logs_card(theme, cx)],
        }
    }
}

/// Why the mount does not start at login. The switch for it can be out of sight.
fn login_card(report: &Report, theme: Theme) -> Option<Stateful<gpui::Div>> {
    let words = report.service.problem.as_ref()?;
    Some(card("login-card", "Mount at login", theme).child(solvable(words, theme)))
}

/// A problem, with a button when macOS has a switch for it.
fn solvable(words: &str, theme: Theme) -> Stateful<gpui::Div> {
    let help = settings_button(words, theme).map(|button| row([button.into_any_element()]));
    problem(words.to_owned()).children(help)
}

fn problem(words: impl Into<SharedString>) -> Stateful<gpui::Div> {
    let words = words.into();
    div()
        .id(words.clone())
        .flex()
        .flex_col()
        .gap_3()
        .child(text("problem", words))
}

fn planned((index, change): (usize, &Change)) -> Stateful<gpui::Div> {
    let becomes = change.replacement.as_ref().map_or(
        "Remove the like: no other version was found".into(),
        |song| format!("Like instead: {song}"),
    );
    div()
        .id(index)
        .child(text("song", change.song.clone()))
        .child(div().pl_4().child(text("becomes", becomes)))
}

impl Render for Panel {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = Theme::of(window.appearance());
        self.text_size.apply(window);
        let content = div()
            .id("content")
            .debug_selector(|| "content".into())
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .gap(SPACE)
            .p(SPACE)
            .overflow_y_scroll()
            .track_scroll(&self.scroll)
            .on_action(cx.listener(|this, find, _, cx| this.reveal(find, cx)))
            .children(self.page(theme, cx));
        let page = div()
            .id("window")
            .role(Role::Application)
            .aria_label(NAME)
            .track_focus(&self.focus)
            .size_full()
            .flex()
            .flex_col()
            .bg(theme.background)
            .text_color(theme.text)
            .text_base()
            .child(self.tabs(theme, cx))
            .child(content)
            .children(self.notice(theme, cx));
        // The frame has a button too.
        frame::around(NAME, page, theme, window)
            .key_context("Panel")
            .on_action(cx.listener(|this, Scroll(pages): &Scroll, _, cx| {
                this.scroll_by(this.scroll.bounds().size.height * *pages, cx);
            }))
            .on_action(|_: &Close, window, _| window.remove_window())
            .on_action(|_: &FocusNext, window, cx| move_focus(true, window, cx))
            .on_action(|_: &FocusPrevious, window, cx| move_focus(false, window, cx))
            .on_action(cx.listener(|this, _: &LargerText, _, cx| {
                this.resize_text(this.text_size.larger(), cx);
            }))
            .on_action(cx.listener(|this, _: &SmallerText, _, cx| {
                this.resize_text(this.text_size.smaller(), cx);
            }))
            .on_action(cx.listener(|this, _: &UsualText, _, cx| {
                this.resize_text(TextSize::USUAL, cx);
            }))
    }
}

/// The title of the window.
pub const NAME: &str = "YTMusicFS settings";
/// The smallest useful window.
pub const SMALLEST: gpui::Size<Pixels> = gpui::Size {
    width: px(360.),
    height: px(400.),
};
/// Shows the first page without scrolling.
pub const USUAL: gpui::Size<Pixels> = gpui::Size {
    width: px(560.),
    height: px(680.),
};

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::backend::tests::{Fake, PLAN};
    use crate::frame::tests::focus_the_frame;
    use crate::player::tests::open_player;
    use gpui::{Modifiers, TestAppContext, VisualTestContext};
    use serde_json::{Value, json};
    use std::cell::RefCell;
    use std::rc::Rc;
    use ytmusicfs::system::{FILES_AND_FOLDERS, LOGIN_ITEMS};

    fn open_view<'a>(
        fake: &Fake,
        cx: &'a mut TestAppContext,
    ) -> (Entity<Panel>, &'a mut VisualTestContext) {
        let player = open_player(fake, cx);
        let backend = fake.backend();
        let (panel, cx) = cx.add_window_view(|window, cx| Panel::new(backend, player, window, cx));
        cx.simulate_resize(USUAL);
        panel.update(cx, |panel, cx| panel.show_page(Page::Folder, cx));
        cx.simulate_accessibility_activation();
        cx.run_until_parked();
        (panel, cx)
    }

    fn open<'a>(fake: &Fake, cx: &'a mut TestAppContext) -> &'a mut VisualTestContext {
        open_view(fake, cx).1
    }

    /// What a screen reader finds: the kind, the words and the state of everything.
    fn shown(cx: &mut VisualTestContext) -> Vec<String> {
        let tree = cx
            .update(|window, _| window.debug_a11y_tree_json())
            .unwrap();
        let tree: Value = serde_json::from_str(&tree).unwrap();
        let nodes = tree["nodes"].as_object().unwrap().values();
        nodes
            .map(|node| {
                let aria = &node["aria"];
                let word = |key: &str| aria[key].as_str().unwrap_or_default().to_owned();
                let state = [
                    (aria["selected"] == true, " (chosen)"),
                    (aria["toggled"] == "True", " (on)"),
                    (
                        aria["on_action"].is_null() && word("role") != "Label",
                        " (off)",
                    ),
                ];
                let is_control =
                    ["Button", "Tab", "RadioButton", "Switch"].contains(&word("role").as_str());
                let state: String = state
                    .into_iter()
                    .filter_map(|(yes, name)| (yes && is_control).then_some(name))
                    .collect();
                format!(
                    "{}: {}{}{state}",
                    word("role"),
                    word("label"),
                    word("value")
                )
            })
            .collect()
    }

    #[track_caller]
    fn assert_shown(cx: &mut VisualTestContext, expected: &[&str]) {
        let shown = shown(cx);
        for line in expected {
            assert!(
                shown.iter().any(|words| words == line),
                "{line}: {shown:#?}"
            );
        }
    }

    #[track_caller]
    fn assert_not_shown(cx: &mut VisualTestContext, words: &str) {
        let shown = shown(cx);
        assert!(!shown.iter().any(|line| line.contains(words)), "{shown:#?}");
    }

    #[track_caller]
    fn click(cx: &mut VisualTestContext, name: &'static str) {
        let bounds = cx.debug_bounds(name).unwrap_or_else(|| panic!("no {name}"));
        cx.simulate_click(bounds.center(), Modifiers::none());
        cx.run_until_parked();
    }

    fn mounted(report: &mut Value) {
        report["browser"] = json!("brave");
        report["mount_point"] = json!("/music");
        report["active_mount"] = json!("/music");
    }

    /// Lets the window notice what another program changed.
    fn wait_for_poll(cx: &mut VisualTestContext) {
        cx.executor().advance_clock(POLL);
        cx.run_until_parked();
    }

    #[gpui::test]
    fn the_first_mount_needs_one_button(cx: &mut TestAppContext) {
        let fake = Fake::default();
        // Mounting makes the status change.
        fake.set_report(mounted);
        std::fs::rename(fake.path("report"), fake.path("mounted")).unwrap();
        fake.set_report(|_| {});
        fake.answer("mount", "mv \"$here/mounted\" \"$here/report\"");
        let cx = open(&fake, cx);
        assert_shown(
            cx,
            &[
                "Tab: Folder (chosen)",
                "Status: Not mounted",
                "Label: Your YouTube Music library becomes a folder when you mount it.",
                "RadioButton: Brave (on)",
                "RadioButton: Firefox",
                "Label: The browser where you are logged in to YouTube Music.",
                "Label: /home/me/Music/ytmusic",
                "Switch: Mount at login",
            ],
        );
        assert_not_shown(cx, "Before the first mount");
        click(cx, "Mount");
        assert_eq!(
            fake.calls(),
            ["mount --mount-point /home/me/Music/ytmusic --browser brave"]
        );
        assert_shown(
            cx,
            &[
                "Status: Mounted",
                "Label: /music",
                "Button: Open folder",
                "Button: Unmount",
                // What a mount uses cannot change under it.
                "RadioButton: Brave (on) (off)",
                "RadioButton: Firefox (off)",
                "Button: Change folder (off)",
                "Label: Unmount to change the browser or the folder.",
            ],
        );
        click(cx, "Firefox");
        click(cx, "Change folder");
        assert!(!cx.did_prompt_for_paths());
        assert_eq!(fake.calls(), Vec::<String>::new());
        fake.set_report(|_| {});
        click(cx, "Unmount");
        assert_eq!(fake.calls(), ["unmount"]);
        assert_shown(cx, &["Status: Not mounted", "Button: Mount"]);
    }

    /// Opens the page about the player.
    fn open_choices<'a>(
        fake: &Fake,
        cx: &'a mut TestAppContext,
    ) -> (Entity<Player>, &'a mut VisualTestContext) {
        let (panel, cx) = open_view(fake, cx);
        // Everything can be seen at once.
        cx.simulate_resize(gpui::size(px(560.), px(5000.)));
        click(cx, "Player");
        (panel.read_with(cx, |panel, _| panel.player.clone()), cx)
    }

    #[gpui::test]
    fn the_player_can_be_changed_here(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let (player, cx) = open_choices(&fake, cx);
        assert_shown(
            cx,
            &[
                "Tab: Player (chosen)",
                "Heading: Windows",
                "Switch: Playlist (on)",
                "Switch: MilkDrop",
                "Heading: Size",
                "RadioGroup: Size",
                "RadioButton: 100%",
                "RadioButton: 200% (on)",
                "RadioButton: YTMusicFS (on)",
                "RadioButton: Winamp 2 (download)",
                "Button: Open a skin file…",
                "Label: Spectrum",
                "RadioGroup: Spectrum",
                "Switch: Peaks (on)",
                "RadioButton: Each for 30 seconds (on)",
                "Heading: Browser",
                "RadioButton: Brave (on)",
            ],
        );
        for name in ["150%", "Playlist", "MilkDrop", "Fire", "Each for 1 minute"] {
            click(cx, name);
        }
        let settings = player.read_with(cx, |player, _| player.settings.clone());
        assert_eq!((settings.size, settings.stay), (Some(150), Some(60)));
        assert_eq!((settings.has_list, settings.has_milkdrop), (false, true));
        assert_shown(
            cx,
            &[
                "Switch: Playlist",
                "Switch: MilkDrop (on)",
                "RadioButton: 150% (on)",
                "RadioButton: 200%",
                "RadioButton: Fire (on)",
                "RadioButton: Each for 1 minute (on)",
            ],
        );
        // It is about the desktop, which only knows the window that is used.
        #[cfg(target_os = "linux")]
        assert_not_shown(cx, "Keep above");
        // This can change in the player too.
        assert_not_shown(cx, "Show all again");
        player.update(cx, |player, cx| {
            player.settings.hidden_presets.insert("Ana".into());
            cx.notify();
        });
        cx.run_until_parked();
        click(cx, "Show all again");
        assert_not_shown(cx, "Show all again");
        assert!(player.read_with(cx, |player, _| player.settings.hidden_presets.is_empty()));
    }

    #[gpui::test]
    fn the_player_is_only_followed_when_its_choices_change(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let (panel, cx) = open_view(&fake, cx);
        let player = panel.read_with(cx, |panel, _| panel.player.clone());
        let count = Rc::new(RefCell::new(0));
        let counted = Rc::clone(&count);
        let _counts = cx.update(|_, cx| cx.observe(&panel, move |_, _| *counted.borrow_mut() += 1));
        let mut change = |volume, shuffles, size| {
            player.update(cx, |player, cx| {
                (player.settings.volume, player.settings.shuffles) = (volume, shuffles);
                player.settings.size = Some(size);
                cx.notify();
            });
            cx.run_until_parked();
            count.replace(0)
        };
        assert_eq!(change(80, false, 100), 1);
        assert_eq!(change(70, true, 100), 0);
        assert_eq!(change(70, true, 125), 1);
    }

    #[gpui::test]
    fn the_page_of_the_player_says_why_it_cannot_play(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.set_report(|report| {
            report["checks"] = json!({
                "fusermount": false, "yt_dlp": false, "js_runtime": true, "cache_writable": false,
            });
        });
        let (_, cx) = open_choices(&fake, cx);
        assert_shown(
            cx,
            &[
                "Heading: Before you can play music",
                "Button: Download (85 MB)",
            ],
        );
        // It plays without these.
        assert_not_shown(cx, "FUSE");
        assert_not_shown(cx, "cache folder");
        fake.set_report(|report| report["browsers"] = json!([]));
        wait_for_poll(cx);
        assert_not_shown(cx, "Download (");
        assert_shown(cx, &["Heading: Before you can play music"]);
        assert_not_shown(cx, "Heading: Browser");
    }

    #[gpui::test]
    fn skins_of_this_computer_are_here(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let skin = fake.path("skins/Blue");
        std::fs::create_dir_all(&skin).unwrap();
        let picture = image::RgbImage::new(275, 116);
        picture.save(skin.join("main.bmp")).unwrap();
        let (player, cx) = open_choices(&fake, cx);
        assert_shown(cx, &["RadioGroup: On this computer", "RadioButton: Blue"]);
        click(cx, "Blue");
        assert_shown(cx, &["RadioButton: Blue (on)", "RadioButton: YTMusicFS"]);
        let worn = player.read_with(cx, |player, _| player.settings.skin.clone());
        assert_eq!(worn, Some(skin));
    }

    #[gpui::test]
    fn skins_with_the_same_name_can_be_chosen(cx: &mut TestAppContext) {
        let fake = Fake::default();
        for folder in ["skins/Blue", "more skins/Blue"] {
            let skin = fake.path(folder);
            std::fs::create_dir_all(&skin).unwrap();
            let picture = image::RgbImage::new(275, 116);
            picture.save(skin.join("main.bmp")).unwrap();
        }
        let (player, cx) = open_choices(&fake, cx);
        // This finds the last one.
        click(cx, "Blue");
        let worn = player.read_with(cx, |player, _| player.settings.skin.clone());
        assert_eq!(worn, Some(fake.path("more skins/Blue")));
    }

    #[gpui::test]
    fn the_choices_are_there_before_the_status(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.answer("status", "exit 1");
        let (_, cx) = open_choices(&fake, cx);
        assert_shown(cx, &["Heading: Windows"]);
        assert_not_shown(cx, "Heading: Browser");
        click(cx, "Folder");
        assert_not_shown(cx, "Heading: Windows");
    }

    #[gpui::test]
    fn the_folder_opens(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.set_report(mounted);
        let (panel, cx) = open_view(&fake, cx);
        // Not the real file manager.
        fake.program(
            "opener",
            "echo \"$*\" >>\"$(dirname \"$0\")/calls\"\nexit 1",
        );
        let prefix = Vec::leak(vec![&*String::leak(
            fake.path("opener").display().to_string(),
        )]);
        panel.update(cx, |panel, _| panel.backend = fake.backend().with(prefix));
        click(cx, "Open folder");
        assert_eq!(fake.calls()[0], format!("{} /music", desktop::OPEN));
        assert_shown(cx, &["Alert: Could not open /music"]);
    }

    #[gpui::test]
    fn a_failure_stays_until_it_is_dismissed(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.answer("mount", "echo 'You are not logged in.'; exit 1");
        let cx = open(&fake, cx);
        click(cx, "Mount");
        wait_for_poll(cx);
        assert_shown(
            cx,
            &["Alert: You are not logged in.", "Status: Not mounted"],
        );
        click(cx, "Dismiss");
        assert_not_shown(cx, "Alert");
        assert_not_shown(cx, "Dismiss");
        // The next attempt also removes it.
        click(cx, "Mount");
        fake.answer("mount", "");
        click(cx, "Mount");
        assert_not_shown(cx, "Alert");
    }

    #[gpui::test]
    fn only_one_thing_runs_at_a_time(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.answer("mount", "echo first; echo second");
        let (panel, cx) = open_view(&fake, cx);
        let details = Rc::new(RefCell::new(Vec::new()));
        let seen = Rc::clone(&details);
        cx.update(|_, cx| {
            cx.observe(&panel, move |panel, cx| {
                let job = panel.read(cx).job.as_ref();
                seen.borrow_mut()
                    .push(job.map(|job| job.detail.to_string()));
            })
            .detach();
            panel.update(cx, Panel::mount);
        });
        assert_shown(cx, &["Status: Mounting…", "Button: Mount (off)"]);
        let place = cx.debug_bounds("Cache").unwrap().center();
        cx.simulate_mouse_down(place, gpui::MouseButton::Left, Modifiers::none());
        cx.simulate_mouse_up(place, gpui::MouseButton::Left, Modifiers::none());
        cx.run_until_parked();
        let details = details.take();
        for detail in ["", "first", "second"] {
            assert!(details.contains(&Some(detail.to_owned())), "{details:?}");
        }
        assert_eq!(details.last(), Some(&None));
        assert_eq!(fake.calls().len(), 1);
        // Pages can change meanwhile.
        assert_shown(cx, &["Tab: Cache (chosen)", "Button: Refresh lists"]);
    }

    #[gpui::test]
    fn missing_programs_are_downloaded(cx: &mut TestAppContext) {
        let fake = Fake::default();
        for missing in ["yt_dlp", "js_runtime"] {
            fake.set_report(|report| report["checks"][missing] = json!(false));
            let cx = open(&fake, cx);
            assert_shown(
                cx,
                &["Heading: Before the first mount", "Button: Mount (off)"],
            );
            click(cx, "Mount");
            assert_eq!(fake.calls(), Vec::<String>::new());
            fake.set_report(|_| {});
            click(cx, "Download (85 MB)");
            assert_eq!(fake.calls(), ["setup"]);
            assert_shown(cx, &["Status: yt-dlp and Deno are ready.", "Button: Mount"]);
            assert_not_shown(cx, "Before the first mount");
        }
    }

    #[gpui::test]
    fn missing_fuse_has_a_command_to_copy(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.set_report(|report| report["checks"]["fusermount"] = json!(false));
        let cx = open(&fake, cx);
        assert_shown(
            cx,
            &[
                &format!("Label: {}", desktop::NO_FOLDER),
                "Label: sudo apt install fuse3",
                "Button: Mount (off)",
                "Switch: Mount at login (off)",
            ],
        );
        click(cx, "Copy command");
        let copied = cx.read_from_clipboard().and_then(|item| item.text());
        assert_eq!(copied.as_deref(), Some("sudo apt install fuse3"));
        assert_shown(cx, &["Status: Copied."]);
        fake.set_report(|report| {
            report["checks"]["fusermount"] = json!(false);
            report["fuse_install_command"] = Value::Null;
        });
        wait_for_poll(cx);
        assert_shown(cx, &[&format!("Label: {}", desktop::GET_FOLDER)]);
        assert_not_shown(cx, "Copy command");
    }

    #[gpui::test]
    fn other_problems_are_explained(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.set_report(|report| {
            report["browsers"] = json!([]);
            report["checks"]["cache_writable"] = json!(false);
        });
        let cx = open(&fake, cx);
        assert_shown(
            cx,
            &[
                "Label: No browser was found. Install Firefox, Chrome, Brave or another browser, \
                 and log in to YouTube Music with it.",
                "Label: YTMusicFS cannot write to its cache folder, ~/.cache/ytmusicfs.",
                "Button: Mount (off)",
            ],
        );
        assert_not_shown(cx, "RadioGroup");
    }

    /// macOS only lets a program read another app's data once someone allows it.
    #[gpui::test]
    fn a_browser_that_macos_closes_has_a_button_for_it(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let problem = format!("macOS does not let it. Turn on Brave in {FILES_AND_FOLDERS}.");
        fake.set_report(|report| report["browser_problem"] = json!(problem));
        let (panel, cx) = open_view(&fake, cx);
        let label = format!("Label: {problem}");
        assert_shown(
            cx,
            &[
                "Heading: Before the first mount",
                &label,
                "Button: Mount (off)",
                "Switch: Mount at login (off)",
            ],
        );
        click(cx, "Open System Settings");
        let page = cx.opened_url().unwrap();
        assert!(page.ends_with("?Privacy_FilesAndFolders"), "{page}");

        // Someone allowed it.
        fake.set_report(|report| report["mount_point"] = json!("/music"));
        wait_for_poll(cx);
        assert_shown(cx, &["Button: Mount"]);
        assert_not_shown(cx, "Before the");
        assert_not_shown(cx, "Open System Settings");

        // Then someone changed their mind, and the window finds out while it mounts.
        fake.answer("mount", &format!("echo 'Mount failed: {problem}'; exit 1"));
        let refuse = |report: &mut Value| {
            report["mount_point"] = json!("/music");
            report["browser_problem"] = json!(problem);
        };
        fake.set_report(refuse);
        click(cx, "Mount");
        assert_shown(cx, &["Heading: Before the next mount", &label]);
        let notice = |cx: &mut VisualTestContext| {
            panel.read_with(cx, |panel, _| {
                panel.notice.clone().map(|notice| notice.text.to_string())
            })
        };
        assert_eq!(notice(cx), None);

        // Another page does not say it.
        click(cx, "Cache");
        fake.answer("cache", &format!("echo '{problem}'; exit 1"));
        fake.set_report(|report| {
            refuse(report);
            report["active_mount"] = json!("/music");
        });
        wait_for_poll(cx);
        click(cx, "Refresh lists");
        assert_eq!(notice(cx), Some(problem.clone()));
        assert_shown(cx, &[&format!("Alert: {problem}"), "Button: Dismiss"]);
        click(cx, "Open System Settings");
        // Another problem is new on the first page too.
        click(cx, "Folder");
        fake.answer("unmount", "echo 'It is busy'; exit 1");
        click(cx, "Unmount");
        assert_eq!(notice(cx).as_deref(), Some("It is busy"));
    }

    #[gpui::test]
    fn a_start_that_macos_stops_has_a_button_for_it(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let problem = format!("macOS does not start it. Turn it on in {LOGIN_ITEMS}.");
        fake.set_report(|report| {
            report["service"]["enabled"] = json!(true);
            report["service"]["problem"] = json!(problem);
        });
        let cx = open(&fake, cx);
        assert_shown(
            cx,
            &["Switch: Mount at login (on)", &format!("Label: {problem}")],
        );
        click(cx, "Open System Settings");
        let page = cx.opened_url().unwrap();
        assert!(page.ends_with("LoginItems-Settings.extension"), "{page}");
    }

    #[gpui::test]
    fn the_browser_is_saved(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let cx = open(&fake, cx);
        click(cx, "Firefox");
        assert_eq!(fake.calls(), ["config set browser firefox"]);
        // One that was not found can still work.
        fake.set_report(|report| report["browser"] = json!("safari"));
        wait_for_poll(cx);
        assert_shown(
            cx,
            &[
                "RadioButton: Brave",
                "RadioButton: Firefox",
                "RadioButton: safari (on)",
            ],
        );
        fake.set_report(|report| report["browser"] = json!("firefox"));
        wait_for_poll(cx);
        assert_shown(cx, &["RadioButton: Brave", "RadioButton: Firefox (on)"]);
        assert_not_shown(cx, "safari");
    }

    #[gpui::test]
    fn the_folder_is_chosen_with_the_desktop(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let (panel, cx) = open_view(&fake, cx);
        let empty = fake.path("empty");
        std::fs::create_dir(&empty).unwrap();
        let full = empty.parent().unwrap().to_owned();
        for (folder, saved) in [(&empty, empty.clone()), (&full, full.join("ytmusic"))] {
            click(cx, "Change folder");
            cx.simulate_path_prompt_response(|options| {
                assert!(options.directories && !options.files && !options.multiple);
                Some(vec![folder.clone()])
            });
            cx.run_until_parked();
            assert_eq!(
                fake.calls(),
                [format!("config set mount-point {}", saved.display())]
            );
        }
        // Something else began while the dialog was open.
        let chosen = |panel: &mut Panel, cx: &mut Context<Panel>| {
            panel.use_folder(Ok(Some(vec!["/other".into()])), cx);
        };
        let busy = "Alert: The folder did not change, because the old one is in use.";
        cx.update(|_, cx| {
            panel.update(cx, |panel, cx| {
                panel.mount(cx);
                chosen(panel, cx);
            });
        });
        assert_shown(cx, &[busy]);
        cx.run_until_parked();
        let calls = fake.calls();
        assert!(
            calls.len() == 1 && calls[0].starts_with("mount "),
            "{calls:?}"
        );
        click(cx, "Dismiss");
        fake.set_report(mounted);
        wait_for_poll(cx);
        cx.update(|_, cx| panel.update(cx, chosen));
        cx.run_until_parked();
        assert_shown(cx, &[busy]);
        assert_eq!(fake.calls(), Vec::<String>::new());
        click(cx, "Dismiss");
        fake.set_report(|_| {});
        wait_for_poll(cx);
        click(cx, "Change folder");
        cx.simulate_path_prompt_response(|_| None);
        cx.run_until_parked();
        assert_eq!(fake.calls(), Vec::<String>::new());
        assert_not_shown(cx, "Alert");
        let error = Err(anyhow::anyhow!("no portal"));
        cx.update(|_, cx| panel.update(cx, |panel, cx| panel.use_folder(error, cx)));
        assert_shown(cx, &["Alert: Could not ask for a folder: no portal"]);
    }

    #[gpui::test]
    fn mounting_at_login_saves_what_it_uses(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let cx = open(&fake, cx);
        fake.set_report(|report| report["service"]["enabled"] = json!(true));
        click(cx, "Mount at login");
        assert_eq!(
            fake.calls(),
            [
                "config set browser brave",
                "config set mount-point /home/me/Music/ytmusic",
                "service install",
            ]
        );
        assert_shown(cx, &["Switch: Mount at login (on)"]);
        fake.set_report(|_| {});
        click(cx, "Mount at login");
        assert_eq!(fake.calls(), ["service uninstall"]);
        assert_shown(cx, &["Switch: Mount at login"]);
    }

    #[gpui::test]
    fn mounting_at_login_needs_systemd(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.set_report(|report| report["service"]["available"] = json!(false));
        let cx = open(&fake, cx);
        assert_shown(cx, &["Switch: Mount at login (off)"]);
        // It can always be turned off.
        fake.set_report(|report| {
            report["service"]["enabled"] = json!(true);
            report["checks"]["fusermount"] = json!(false);
        });
        wait_for_poll(cx);
        assert_shown(cx, &["Switch: Mount at login (on)"]);
    }

    #[gpui::test]
    fn a_service_follows_a_program_that_moved(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.set_report(|report| {
            report["service"] = json!({"available": true, "enabled": true, "broken": true});
        });
        let cx = open(&fake, cx);
        assert_eq!(
            fake.calls(),
            [
                "config set browser brave",
                "config set mount-point /home/me/Music/ytmusic",
                "service install",
            ]
        );
        // Once is enough, also when it did not help.
        wait_for_poll(cx);
        assert_eq!(fake.calls(), Vec::<String>::new());
        // A service that the user turned off stays off.
        fake.set_report(|report| {
            report["service"] = json!({"available": true, "enabled": false, "broken": true});
        });
        let cx = open(&fake, cx);
        assert_eq!(fake.calls(), Vec::<String>::new());
        wait_for_poll(cx);
    }

    #[gpui::test]
    fn the_cache_is_only_deleted_after_a_question(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.set_report(|report| report["cache"] = json!({"songs": 12, "bytes": 84_250_000}));
        let cx = open(&fake, cx);
        click(cx, "Cache");
        assert_shown(cx, &["Label: 12 songs, 84.2 MB"]);
        click(cx, "Refresh lists");
        assert_eq!(fake.calls(), ["cache refresh"]);
        assert_shown(
            cx,
            &["Status: YTMusicFS gets your lists from YouTube Music again."],
        );
        click(cx, "Dismiss");
        click(cx, "Delete cache…");
        assert_shown(
            cx,
            &[
                "Label: Delete 12 songs from this computer? Your YouTube Music account does not \
                 change.",
            ],
        );
        assert_not_shown(cx, "Refresh lists");
        click(cx, "Keep");
        assert_not_shown(cx, "Button: Delete (");
        assert_eq!(fake.calls(), Vec::<String>::new());
        // Another page forgets the question.
        click(cx, "Delete cache…");
        click(cx, "Folder");
        click(cx, "Cache");
        click(cx, "Delete cache…");
        click(cx, "Delete");
        assert_eq!(fake.calls(), ["cache clear"]);
        assert_shown(
            cx,
            &["Status: The songs are gone.", "Button: Refresh lists"],
        );
        fake.set_report(mounted);
        wait_for_poll(cx);
        click(cx, "Delete cache…");
        click(cx, "Delete");
        assert_shown(cx, &["Status: The songs will be gone in a few seconds."]);
    }

    #[gpui::test]
    fn a_repair_shows_its_plan_first(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.answer("repair", PLAN);
        fake.set_report(|report| report["browser"] = json!("brave"));
        let (panel, cx) = open_view(&fake, cx);
        click(cx, "Cache");
        cx.update(|_, cx| panel.update(cx, Panel::find_dead_songs));
        assert_shown(cx, &["Status: Checking your liked songs…"]);
        assert_not_shown(cx, "Dismiss");
        cx.run_until_parked();
        assert_not_shown(cx, "Status");
        assert_shown(
            cx,
            &[
                "Label: These changes are for your YouTube Music account:",
                "Label: 24/7 (Live)",
                "Label: Like instead: 24 / 7 (Live)",
                "Label: Artist - Gone.m4a",
                "Label: Remove the like: no other version was found",
            ],
        );
        assert_not_shown(cx, "Check liked songs");
        assert_eq!(fake.calls(), ["repair"]);
        click(cx, "Cancel");
        assert_eq!(fake.calls(), ["answer: n"]);
        assert_not_shown(cx, "Status");
        click(cx, "Check liked songs");
        click(cx, "Apply changes");
        assert_eq!(fake.calls(), ["repair", "answer: y"]);
        assert_shown(
            cx,
            &[
                "Status: Liked songs: checked 2, repaired 1",
                "Button: Check liked songs",
            ],
        );
        for (counts, status) in [
            (
                "checked 0, repaired 0",
                "YTMusicFS knows of no broken liked songs. It notices one when it cannot play it.",
            ),
            (
                "checked 1, repaired 0",
                "Nothing to change now: checked 1, repaired 0",
            ),
        ] {
            fake.answer("repair", &format!("echo 'Liked songs repair: {counts}'"));
            click(cx, "Dismiss");
            click(cx, "Check liked songs");
            assert_shown(cx, &[&format!("Status: {status}")]);
        }
    }

    #[gpui::test]
    fn a_repair_needs_a_browser_and_programs(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let cx = open(&fake, cx);
        click(cx, "Cache");
        assert_shown(
            cx,
            &[
                "Label: Mount your music folder once first.",
                "Button: Check liked songs (off)",
            ],
        );
        fake.set_report(|report| {
            report["browser"] = json!("brave");
            report["checks"]["yt_dlp"] = json!(false);
        });
        wait_for_poll(cx);
        assert_shown(cx, &["Button: Check liked songs (off)"]);
        fake.set_report(|report| report["browser"] = json!("brave"));
        wait_for_poll(cx);
        assert_shown(cx, &["Button: Check liked songs"]);
        assert_not_shown(cx, "once first");
    }

    #[gpui::test]
    fn the_log_can_be_copied(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let cx = open(&fake, cx);
        click(cx, "Logs");
        assert_eq!(fake.calls(), ["logs --tail 300"]);
        assert_shown(
            cx,
            &[
                "Label: Nothing yet.",
                "Button: Copy (off)",
                "Label: Version 1.2.3",
            ],
        );
        fake.answer("logs", "echo one; echo two");
        click(cx, "Refresh");
        assert_shown(cx, &["Label: one\ntwo"]);
        click(cx, "Copy");
        let copied = cx.read_from_clipboard().and_then(|item| item.text());
        assert_eq!(copied.as_deref(), Some("one\ntwo"));
        fake.answer("logs", "echo 'No log file found' >&2; exit 1");
        click(cx, "Refresh");
        assert_shown(cx, &["Label: No log file found"]);
    }

    #[gpui::test]
    fn a_long_log_starts_at_its_end(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.answer("logs", "seq 300");
        let (panel, cx) = open_view(&fake, cx);
        click(cx, "Logs");
        let offset =
            |cx: &mut VisualTestContext| panel.read_with(cx, |panel, _| panel.scroll.offset().y);
        let end = panel.read_with(cx, |panel, _| panel.scroll.max_offset().y);
        assert!(end > px(1000.));
        assert_eq!(offset(cx), -end);
        let height = panel.read_with(cx, |panel, _| panel.scroll.bounds().size.height);
        for (keys, expected) in [
            ("home", px(0.)),
            ("down", height * -0.1),
            ("pagedown", height * -1.),
            ("up", height * -0.9),
            ("pageup", px(0.)),
            ("pageup", px(0.)),
            ("end", -end),
            ("down", -end),
        ] {
            cx.simulate_keystrokes(keys);
            let distance = offset(cx) - expected;
            assert!(distance.abs() < px(0.1), "{keys}: {distance}");
        }
        // Other pages start at their top.
        click(cx, "Folder");
        assert_eq!(offset(cx), px(0.));
    }

    #[gpui::test]
    fn an_unknown_status_is_not_an_answer(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.answer("status", "echo 'no home'; exit 1");
        let (panel, cx) = open_view(&fake, cx);
        assert_shown(
            cx,
            &["Heading: Looking at this computer…", "Alert: no home"],
        );
        assert_not_shown(cx, "Dismiss");
        // Nothing to press does anything yet.
        cx.update(|_, cx| {
            panel.update(cx, |panel, cx| {
                assert!(!panel.is_ready());
                panel.mount(cx);
                panel.start_at_login(true, cx);
                panel.answer_repair(true, cx);
            });
        });
        cx.run_until_parked();
        assert_eq!(fake.calls(), Vec::<String>::new());
        fake.set_report(|_| {});
        wait_for_poll(cx);
        assert_not_shown(cx, "Alert");
        assert_shown(cx, &["Status: Not mounted"]);
        // The last known status stays when a later one fails.
        fake.answer("status", "echo 'no home'; exit 1");
        wait_for_poll(cx);
        assert_shown(cx, &["Status: Not mounted", "Alert: no home"]);
        assert!(panel.read_with(cx, |panel, _| panel.is_ready()));
    }

    #[gpui::test]
    fn an_unchanged_status_draws_nothing(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let (panel, cx) = open_view(&fake, cx);
        let draws = Rc::new(RefCell::new(0));
        let seen = Rc::clone(&draws);
        cx.update(|_, cx| {
            cx.observe(&panel, move |_, _| *seen.borrow_mut() += 1)
                .detach();
        });
        wait_for_poll(cx);
        assert_eq!(*draws.borrow(), 0);
        fake.set_report(mounted);
        wait_for_poll(cx);
        assert_eq!(*draws.borrow(), 1);
    }

    #[gpui::test]
    fn a_closed_window_asks_nothing(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.answer("mount", "echo line");
        let (panel, cx) = open_view(&fake, cx);
        fake.answer("status", "echo status >>\"$here/calls\"");
        // The window can also close while something runs, or while it asks.
        cx.update(|window, cx| {
            panel.update(cx, |panel, cx| {
                panel.mount(cx);
                panel.choose_folder(cx);
                panel.fetch_logs(cx);
            });
            window.remove_window();
        });
        drop(panel);
        cx.executor().advance_clock(POLL);
        cx.run_until_parked();
        assert!(!fake.calls().contains(&"status".to_owned()));
    }

    /// What waits for the next look ends too.
    #[gpui::test]
    async fn nobody_looks_for_a_closed_window(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let (panel, cx) = open_view(&fake, cx);
        let closed = panel.downgrade();
        cx.update(|window, _| window.remove_window());
        drop(panel);
        cx.run_until_parked();
        let mut cx = cx.to_async();
        assert!(Panel::poll(closed, &mut cx).await.is_err());
    }

    /// The control that has the keyboard.
    fn focused(cx: &mut VisualTestContext) -> String {
        let tree = cx
            .update(|window, _| window.debug_a11y_tree_json())
            .unwrap();
        let tree: Value = serde_json::from_str(&tree).unwrap();
        let node = tree["gpui_focus"].as_str().unwrap_or_default();
        tree["nodes"][node]["aria"]["label"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    }

    #[gpui::test]
    fn the_keyboard_reaches_everything(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let cx = open(&fake, cx);
        // Large text in a small window: nothing fits without scrolling.
        cx.simulate_resize(SMALLEST);
        for _ in 0..20 {
            cx.simulate_keystrokes("ctrl-=");
        }
        let order = [
            "Player",
            "Folder",
            "Cache",
            "Logs",
            "Mount",
            "Brave",
            "Firefox",
            "Change folder",
            "Mount at login",
        ];
        let window = gpui::Bounds::new(gpui::Point::default(), SMALLEST);
        for name in order.into_iter().chain(["Player"]) {
            cx.simulate_keystrokes("tab");
            cx.run_until_parked();
            assert_eq!(focused(cx), name);
            let place = cx.debug_bounds(name).unwrap();
            assert!(place.top() >= px(0.), "{name}: {place:?}");
            assert!(place.is_contained_within(&window), "{name}: {place:?}");
        }
        for name in ["Mount at login", "Change folder", "Firefox"] {
            cx.simulate_keystrokes("shift-tab");
            cx.run_until_parked();
            assert_eq!(focused(cx), name);
        }
        cx.simulate_keystrokes("enter");
        cx.simulate_event(gpui::KeyUpEvent {
            keystroke: gpui::Keystroke::parse("enter").unwrap(),
        });
        cx.run_until_parked();
        assert_eq!(fake.calls(), ["config set browser firefox"]);
    }

    #[gpui::test]
    fn the_button_of_the_frame_leaves_the_keyboard(cx: &mut TestAppContext) {
        let fake = Fake::default();
        let (panel, cx) = open_view(&fake, cx);
        focus_the_frame(cx);
        assert_eq!(focused(cx), "Close");
        cx.simulate_keystrokes("ctrl-=");
        assert_eq!(panel.read_with(cx, |panel, _| panel.text_size.0), 18.);
        for (key, name) in [("tab", "Player"), ("shift-tab", "Close"), ("tab", "Player")] {
            cx.simulate_keystrokes(key);
            cx.run_until_parked();
            assert_eq!(focused(cx), name);
        }
        focus_the_frame(cx);
        cx.simulate_keystrokes("ctrl-w");
        // Only the player is left.
        assert_eq!(cx.cx.windows().len(), 1);
    }

    #[gpui::test]
    fn shortcuts_work_after_a_control_is_gone(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.answer("mount", "exit 1");
        let (panel, cx) = open_view(&fake, cx);
        click(cx, "Mount");
        // This button disappears when it is pressed.
        click(cx, "Dismiss");
        cx.simulate_keystrokes("tab");
        cx.run_until_parked();
        assert_ne!(focused(cx), "");
        let size = |cx: &mut VisualTestContext| panel.read_with(cx, |panel, _| panel.text_size.0);
        let height = |cx: &mut VisualTestContext| cx.debug_bounds("Player").unwrap().size.height;
        assert_eq!((size(cx), height(cx)), (16., px(48.)));
        cx.simulate_keystrokes("ctrl-+ ctrl-=");
        assert_eq!((size(cx), height(cx)), (20., px(60.)));
        cx.simulate_keystrokes("ctrl--");
        assert_eq!(size(cx), 18.);
        cx.simulate_keystrokes("ctrl-0");
        assert_eq!(size(cx), 16.);
        cx.simulate_keystrokes("ctrl--");
        assert_eq!(size(cx), 16.);
        for _ in 0..20 {
            cx.simulate_keystrokes("ctrl-=");
        }
        assert_eq!(size(cx), 32.);
        // The test platform ignores this.
        cx.simulate_keystrokes("ctrl-q");
    }

    #[gpui::test]
    fn every_control_is_large_enough(cx: &mut TestAppContext) {
        let fake = Fake::default();
        fake.set_report(|report| {
            report["checks"] = json!({
                "fusermount": false, "yt_dlp": false, "js_runtime": false, "cache_writable": false,
            });
        });
        let cx = open(&fake, cx);
        for name in [
            "Player",
            "Mount",
            "Download (85 MB)",
            "Copy command",
            "Brave",
            "Change folder",
            "Mount at login",
        ] {
            let size = cx.debug_bounds(name).unwrap().size;
            assert!(
                size.height >= px(48.) && size.width >= px(48.),
                "{name}: {size:?}"
            );
        }
    }

    #[test]
    fn a_control_moves_into_view() {
        let area = |top: f32, height: f32| {
            Bounds::new(
                gpui::point(px(0.), px(top)),
                gpui::size(px(100.), px(height)),
            )
        };
        let page = area(100., 200.);
        for (control, expected) in [
            // Visible, with its margin.
            (area(108., 50.), 0.),
            (area(242., 50.), 0.),
            // Above and below.
            (area(90., 50.), 18.),
            (area(250., 50.), -8.),
            // Too large for the page.
            (area(250., 500.), -142.),
            (area(108., 500.), 0.),
            (area(50., 500.), 58.),
        ] {
            assert_eq!(distance(page, control), px(expected), "{control:?}");
        }
    }

    #[test]
    fn sizes_and_counts_are_readable() {
        for (bytes, text) in [
            (0, "0 bytes"),
            (999, "999 bytes"),
            (1000, "1.0 KB"),
            (999_999, "999.9 KB"),
            (84_250_000, "84.2 MB"),
            (1_260_000_000, "1.2 GB"),
            (3_000_000_000_000, "3.0 TB"),
            (4_500_000_000_000_000, "4500.0 TB"),
        ] {
            assert_eq!(size(bytes), text);
        }
        assert_eq!([0, 1, 2].map(songs), ["0 songs", "1 song", "2 songs"]);
    }
}
