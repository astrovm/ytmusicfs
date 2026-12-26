//! A line of text that the user writes.

use std::ops::Range;

use gpui::{
    App, Bounds, ClipboardItem, Context, CursorStyle, ElementInputHandler, EntityInputHandler,
    FocusHandle, Focusable, KeyDownEvent, MouseButton, MouseDownEvent, MouseMoveEvent, Pixels,
    Point, Role, ShapedLine, SharedString, TextRun, UTF16Selection, UnderlineStyle, Window, canvas,
    div, fill, point, prelude::*, px, rems, size,
};

use crate::theme::Theme;

pub struct Field {
    /// What a screen reader calls it, and what it shows while it is empty.
    name: SharedString,
    text: String,
    /// In bytes. The cursor is at the end, which can be before the start.
    start: usize,
    end: usize,
    /// Letters that the input method can still change.
    marked: Option<Range<usize>>,
    focus: FocusHandle,
    /// The last line that was drawn, and where.
    line: Option<(ShapedLine, Bounds<Pixels>)>,
}

impl Field {
    pub fn new(name: impl Into<SharedString>, cx: &mut Context<Self>) -> Self {
        Self {
            name: name.into(),
            text: String::new(),
            start: 0,
            end: 0,
            marked: None,
            focus: cx.focus_handle(),
            line: None,
        }
    }

    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Starts again with another name.
    pub fn reset(&mut self, name: impl Into<SharedString>, cx: &mut Context<Self>) {
        self.name = name.into();
        self.text.clear();
        (self.start, self.end, self.marked) = (0, 0, None);
        cx.notify();
    }

    fn selection(&self) -> Range<usize> {
        self.start.min(self.end)..self.start.max(self.end)
    }

    /// Puts this in the place of the selection, or of another range.
    fn replace(&mut self, range: Option<Range<usize>>, text: &str) -> Range<usize> {
        let marked = self.marked.take();
        let range = range.or(marked).unwrap_or_else(|| self.selection());
        // It is one line.
        let text = text.replace(['\r', '\n'], " ");
        self.text.replace_range(range.clone(), &text);
        let new = range.start..range.start + text.len();
        (self.start, self.end) = (new.end, new.end);
        new
    }

    /// The next place for the cursor in one direction.
    fn beside(&self, forward: bool, by_word: bool) -> usize {
        let (before, after) = self.text.split_at(self.end);
        let is_space = char::is_whitespace;
        match (forward, by_word) {
            (false, false) => before
                .char_indices()
                .next_back()
                .map_or(0, |(place, _)| place),
            (true, false) => self.end + after.chars().next().map_or(0, char::len_utf8),
            (false, true) => {
                let word = before.trim_end();
                word.rfind(is_space).map_or(0, |place| place + 1)
            }
            (true, true) => {
                let rest = after.trim_start();
                let word = rest.find(is_space).unwrap_or(rest.len());
                self.end + after.len() - rest.len() + word
            }
        }
    }

    /// Does what a key means in a text. Returns whether it means something.
    fn type_key(&mut self, event: &KeyDownEvent, cx: &mut Context<Self>) -> bool {
        let modifiers = event.keystroke.modifiers;
        let key = event.keystroke.key.as_str();
        let by_word = modifiers.control;
        match key {
            "left" | "right" => {
                let selection = self.selection();
                self.end = match key {
                    // Without Shift, the selection only ends.
                    "left" if !modifiers.shift && !selection.is_empty() => selection.start,
                    "right" if !modifiers.shift && !selection.is_empty() => selection.end,
                    _ => self.beside(key == "right", by_word),
                };
            }
            "home" => self.end = 0,
            "end" => self.end = self.text.len(),
            "backspace" | "delete" => {
                if self.selection().is_empty() {
                    self.end = self.beside(key == "delete", by_word);
                }
                let selection = self.selection();
                self.replace(Some(selection), "");
            }
            "a" if modifiers.control => (self.start, self.end) = (0, self.text.len()),
            "c" | "x" if modifiers.control => {
                let selection = self.selection();
                if !selection.is_empty() {
                    let text = self.text[selection.clone()].to_owned();
                    cx.write_to_clipboard(ClipboardItem::new_string(text));
                    if key == "x" {
                        self.replace(Some(selection), "");
                    }
                }
            }
            "v" if modifiers.control => {
                let text = cx.read_from_clipboard().and_then(|item| item.text());
                self.replace(None, text.unwrap_or_default().trim());
            }
            _ => return false,
        }
        if ["left", "right", "home", "end"].contains(&key) && !modifiers.shift {
            self.start = self.end;
        }
        cx.notify();
        true
    }

    /// The place in the text that is closest to the pointer.
    fn place(&self, position: Point<Pixels>) -> usize {
        self.line.as_ref().map_or(0, |(line, bounds)| {
            line.closest_index_for_x(position.x - bounds.left())
                .min(self.text.len())
        })
    }

    /// Input methods count in UTF-16.
    fn to_utf16(&self, place: usize) -> usize {
        self.text[..place].encode_utf16().count()
    }

    fn place_of(&self, place: usize) -> usize {
        let mut count = 0;
        let mut letters = self.text.char_indices();
        let end = letters.find(|(_, letter)| {
            let is_there = count >= place;
            count += letter.len_utf16();
            is_there
        });
        end.map_or(self.text.len(), |(place, _)| place)
    }

    fn range_of(&self, range: &Range<usize>) -> Range<usize> {
        self.place_of(range.start)..self.place_of(range.end)
    }

    fn range_to_utf16(&self, range: &Range<usize>) -> Range<usize> {
        self.to_utf16(range.start)..self.to_utf16(range.end)
    }

    /// Prepares the line for drawing.
    fn shape(&self, theme: Theme, window: &Window) -> ShapedLine {
        let style = window.text_style();
        let is_empty = self.text.is_empty();
        let text = if is_empty {
            self.name.clone()
        } else {
            self.text.clone().into()
        };
        let color = if is_empty { theme.muted } else { theme.text };
        let run = |length: usize, is_marked: bool| TextRun {
            len: length,
            font: style.font(),
            color: color.into(),
            background_color: None,
            underline: is_marked.then(|| UnderlineStyle {
                thickness: px(1.),
                color: Some(color.into()),
                wavy: false,
            }),
            strikethrough: None,
        };
        let marked = self.marked.clone().filter(|_| !is_empty).unwrap_or(0..0);
        let runs = [
            run(marked.start, false),
            run(marked.len(), true),
            run(text.len() - marked.end, false),
        ];
        let runs: Vec<_> = runs.into_iter().filter(|run| run.len > 0).collect();
        let size = style.font_size.to_pixels(window.rem_size());
        window.text_system().shape_line(text, size, &runs, None)
    }
}

impl EntityInputHandler for Field {
    fn text_for_range(
        &mut self,
        range: Range<usize>,
        actual: &mut Option<Range<usize>>,
        _: &mut Window,
        _: &mut Context<Self>,
    ) -> Option<String> {
        let range = self.range_of(&range);
        *actual = Some(self.range_to_utf16(&range));
        self.text.get(range).map(str::to_owned)
    }

    fn selected_text_range(
        &mut self,
        _: bool,
        _: &mut Window,
        _: &mut Context<Self>,
    ) -> Option<UTF16Selection> {
        Some(UTF16Selection {
            range: self.range_to_utf16(&self.selection()),
            reversed: self.end < self.start,
        })
    }

    fn marked_text_range(&self, _: &mut Window, _: &mut Context<Self>) -> Option<Range<usize>> {
        self.marked.as_ref().map(|range| self.range_to_utf16(range))
    }

    fn unmark_text(&mut self, _: &mut Window, _: &mut Context<Self>) {
        self.marked = None;
    }

    fn replace_text_in_range(
        &mut self,
        range: Option<Range<usize>>,
        text: &str,
        _: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let range = range.map(|range| self.range_of(&range));
        self.replace(range, text);
        cx.notify();
    }

    fn replace_and_mark_text_in_range(
        &mut self,
        range: Option<Range<usize>>,
        text: &str,
        selected: Option<Range<usize>>,
        _: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let range = range.map(|range| self.range_of(&range));
        let new = self.replace(range, text);
        if let Some(selected) = selected {
            let start = self.to_utf16(new.start);
            let selected = start + selected.start..start + selected.end;
            let selected = self.range_of(&selected);
            (self.start, self.end) = (selected.start, selected.end);
        }
        self.marked = Some(new).filter(|new| !new.is_empty());
        cx.notify();
    }

    fn bounds_for_range(
        &mut self,
        range: Range<usize>,
        bounds: Bounds<Pixels>,
        _: &mut Window,
        _: &mut Context<Self>,
    ) -> Option<Bounds<Pixels>> {
        let range = self.range_of(&range);
        let (line, _) = self.line.as_ref()?;
        let at = |place| bounds.left() + line.x_for_index(place);
        Some(Bounds::from_corners(
            point(at(range.start), bounds.top()),
            point(at(range.end), bounds.bottom()),
        ))
    }

    fn character_index_for_point(
        &mut self,
        position: Point<Pixels>,
        _: &mut Window,
        _: &mut Context<Self>,
    ) -> Option<usize> {
        Some(self.to_utf16(self.place(position)))
    }
}

impl Focusable for Field {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus.clone()
    }
}

impl Render for Field {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = Theme::of(window.appearance());
        let entity = cx.entity();
        let shaped = entity.clone();
        let line = canvas(
            move |bounds, window, cx| {
                shaped.update(cx, |field, _| {
                    let line = field.shape(theme, window);
                    // The end of a long text is where the user writes.
                    let cursor = line.x_for_index(field.end.min(field.text.len()));
                    let hidden = (cursor + px(2.) - bounds.size.width).max(px(0.));
                    let start = point(bounds.left() - hidden, bounds.top());
                    let place = Bounds::new(start, bounds.size);
                    field.line = Some((line.clone(), place));
                    (line, place)
                })
            },
            move |bounds, (line, place), window, cx| {
                let field = entity.read(cx);
                let focus = field.focus.clone();
                let at = |index| place.left() + line.x_for_index(index);
                let selection = field.selection();
                let is_empty = field.text.is_empty();
                let cursor = if is_empty {
                    place.left()
                } else {
                    at(field.end)
                };
                let selected = (!is_empty && !selection.is_empty()).then(|| {
                    Bounds::from_corners(
                        point(at(selection.start), place.top()),
                        point(at(selection.end), place.bottom()),
                    )
                });
                window.handle_input(&focus, ElementInputHandler::new(bounds, entity), cx);
                if let Some(selected) = selected {
                    let mut color = theme.accent;
                    color.a = 0.4;
                    window.paint_quad(fill(selected, color));
                }
                // Only fails for letters that the fonts do not have.
                let _no_glyph = line.paint(
                    place.origin,
                    bounds.size.height,
                    gpui::TextAlign::Left,
                    None,
                    window,
                    cx,
                );
                if focus.is_focused(window) {
                    let cursor =
                        Bounds::new(point(cursor, place.top()), size(px(2.), place.size.height));
                    window.paint_quad(fill(cursor, theme.text));
                }
            },
        );
        div()
            .id("field")
            .debug_selector(|| "field".into())
            .role(Role::TextInput)
            .aria_label(self.name.clone())
            .aria_value(SharedString::from(self.text.clone()))
            .track_focus(&self.focus)
            .tab_index(0)
            .flex_1()
            .min_w(rems(12.))
            .h(rems(3.))
            .px_3()
            .flex()
            .items_center()
            .rounded_lg()
            .border_2()
            .border_color(theme.border)
            .bg(theme.card)
            .cursor(CursorStyle::IBeam)
            .focus(|style| style.border_color(theme.accent))
            .on_key_down(cx.listener(|this, event, _, cx| {
                if this.type_key(event, cx) {
                    cx.stop_propagation();
                }
            }))
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, event: &MouseDownEvent, window, cx| {
                    window.focus(&this.focus, cx);
                    this.end = this.place(event.position);
                    if !event.modifiers.shift {
                        this.start = this.end;
                    }
                    cx.notify();
                }),
            )
            .on_mouse_move(cx.listener(|this, event: &MouseMoveEvent, _, cx| {
                if event.pressed_button == Some(MouseButton::Left) {
                    this.end = this.place(event.position);
                    cx.notify();
                }
            }))
            .child(
                div()
                    .flex_1()
                    .h(rems(1.5))
                    .overflow_hidden()
                    .child(line.size_full()),
            )
    }
}
