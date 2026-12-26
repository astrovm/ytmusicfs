//! A line of text that the user writes.

use std::ops::Range;

use gpui::{
    App, Bounds, ClipboardItem, Context, CursorStyle, ElementInputHandler, EntityInputHandler,
    FocusHandle, Focusable, Font, KeyDownEvent, MouseButton, MouseDownEvent, MouseMoveEvent,
    Pixels, Point, Role, ShapedLine, SharedString, TextRun, UTF16Selection, UnderlineStyle, Window,
    canvas, div, fill, point, prelude::*, px, rems, size,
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
            focus: cx.focus_handle().tab_stop(true),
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
            // The line can be older than the text.
            let place = line.closest_index_for_x(position.x - bounds.left());
            self.text.floor_char_boundary(place)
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

    /// The visible words, and what their parts look like.
    fn parts(&self, theme: Theme, font: &Font) -> (SharedString, Vec<TextRun>) {
        let is_empty = self.text.is_empty();
        let text = if is_empty {
            self.name.clone()
        } else {
            self.text.clone().into()
        };
        let color = if is_empty { theme.muted } else { theme.text };
        let run = |length: usize, is_marked: bool| TextRun {
            len: length,
            font: font.clone(),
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
        let runs = runs.into_iter().filter(|run| run.len > 0).collect();
        (text, runs)
    }

    /// Where the selected letters and the cursor are.
    fn marks(
        &self,
        line: &ShapedLine,
        place: Bounds<Pixels>,
    ) -> (Option<Bounds<Pixels>>, Bounds<Pixels>) {
        let at = |index| place.left() + line.x_for_index(index);
        let selection = self.selection();
        let selected = (!selection.is_empty()).then(|| {
            Bounds::from_corners(
                point(at(selection.start), place.top()),
                point(at(selection.end), place.bottom()),
            )
        });
        let cursor = point(at(self.end), place.top());
        let cursor = Bounds::new(cursor, size(px(2.), place.size.height));
        (selected, cursor)
    }

    /// Prepares the line for drawing.
    fn shape(&self, theme: Theme, window: &Window) -> ShapedLine {
        let style = window.text_style();
        let (text, runs) = self.parts(theme, &style.font());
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
        // The start of a long text is outside of the field.
        let (line, place) = self.line.as_ref()?;
        let at = |index| place.left() + line.x_for_index(index);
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
                let (selected, cursor) = field.marks(&line, place);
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

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use gpui::{Entity, Modifiers, TestAppContext, VisualTestContext};

    fn open(cx: &mut TestAppContext) -> (Entity<Field>, &mut VisualTestContext) {
        let (field, cx) = cx.add_window_view(|window, cx| {
            let field = Field::new("Words", cx);
            window.focus(&field.focus, cx);
            field
        });
        cx.simulate_resize(size(px(200.), px(48.)));
        cx.run_until_parked();
        (field, cx)
    }

    /// The text with the selection between brackets, or the cursor as a line.
    fn shown(field: &Entity<Field>, cx: &VisualTestContext) -> String {
        field.read_with(cx, |field, _| {
            let mut text = field.text.clone();
            if field.start == field.end {
                text.insert(field.end, '|');
            } else {
                let (start, end) = (field.start, field.end);
                let marks = if start < end { ('[', '>') } else { ('<', ']') };
                text.insert(start.max(end), marks.1);
                text.insert(start.min(end), marks.0);
            }
            text
        })
    }

    #[gpui::test]
    fn keys_write_and_move(cx: &mut TestAppContext) {
        let (field, cx) = open(cx);
        cx.simulate_input("añb cd");
        assert_eq!(
            field.read_with(cx, |field, _| field.text().to_owned()),
            "añb cd"
        );
        for (keys, expected) in [
            ("left", "añb c|d"),
            ("backspace", "añb |d"),
            ("home", "|añb d"),
            ("left", "|añb d"),
            ("backspace", "|añb d"),
            ("right right", "añ|b d"),
            ("backspace", "a|b d"),
            ("delete", "a| d"),
            ("end", "a d|"),
            ("delete", "a d|"),
            ("right", "a d|"),
            ("shift-left shift-left", "a< d]"),
            ("shift-right", "a <d]"),
            ("left", "a |d"),
            ("shift-end", "a [d>"),
            ("right", "a d|"),
            ("shift-home", "<a d]"),
            ("right", "a d|"),
            ("ctrl-a", "[a d>"),
            ("left", "|a d"),
            ("shift-end x", "x|"),
            ("up", "x|"),
            ("y z shift-left shift-left backspace", "x|"),
            ("y z shift-left delete", "xy|"),
        ] {
            cx.simulate_keystrokes(keys);
            assert_eq!(shown(&field, cx), expected, "{keys}");
        }
    }

    #[gpui::test]
    fn control_moves_by_words(cx: &mut TestAppContext) {
        let (field, cx) = open(cx);
        cx.simulate_input("one  two three");
        for (keys, expected) in [
            ("ctrl-left", "one  two |three"),
            ("ctrl-left", "one  |two three"),
            ("ctrl-left", "|one  two three"),
            ("ctrl-left", "|one  two three"),
            ("ctrl-right", "one|  two three"),
            ("ctrl-right", "one  two| three"),
            ("ctrl-right", "one  two three|"),
            ("ctrl-right", "one  two three|"),
            ("ctrl-backspace", "one  two |"),
            ("home ctrl-delete", "|  two "),
        ] {
            cx.simulate_keystrokes(keys);
            assert_eq!(shown(&field, cx), expected, "{keys}");
        }
    }

    #[gpui::test]
    fn the_clipboard_works(cx: &mut TestAppContext) {
        let (field, cx) = open(cx);
        cx.simulate_input("one two");
        let copied = |cx: &VisualTestContext| {
            let item = cx.read_from_clipboard();
            item.and_then(|item| item.text())
        };
        cx.simulate_keystrokes("ctrl-c");
        assert_eq!(copied(cx), None);
        cx.simulate_keystrokes("ctrl-shift-left ctrl-c");
        assert_eq!(copied(cx).as_deref(), Some("two"));
        assert_eq!(shown(&field, cx), "one <two]");
        cx.simulate_keystrokes("ctrl-x");
        assert_eq!(shown(&field, cx), "one |");
        cx.write_to_clipboard(ClipboardItem::new_string(" a\nb\r\nc\n".into()));
        cx.simulate_keystrokes("ctrl-v");
        assert_eq!(shown(&field, cx), "one a b  c|");
        // Without Control, these are letters.
        cx.simulate_input("acxv");
        assert_eq!(shown(&field, cx), "one a b  cacxv|");
    }

    #[gpui::test]
    fn the_pointer_moves_the_cursor(cx: &mut TestAppContext) {
        let (field, cx) = open(cx);
        cx.simulate_input("one two three");
        let place = |cx: &VisualTestContext, index| {
            field.read_with(cx, |field, _| {
                let (line, bounds) = field.line.as_ref().unwrap();
                point(bounds.left() + line.x_for_index(index), bounds.center().y)
            })
        };
        let left = Some(MouseButton::Left);
        let start = place(cx, 4);
        cx.simulate_mouse_down(start, MouseButton::Left, Modifiers::none());
        assert_eq!(shown(&field, cx), "one |two three");
        cx.simulate_mouse_move(place(cx, 7), left, Modifiers::none());
        assert_eq!(shown(&field, cx), "one [two> three");
        cx.simulate_mouse_up(place(cx, 7), MouseButton::Left, Modifiers::none());
        cx.simulate_mouse_move(place(cx, 1), None, Modifiers::none());
        assert_eq!(shown(&field, cx), "one [two> three");
        cx.simulate_click(place(cx, 0), Modifiers::shift());
        assert_eq!(shown(&field, cx), "<one ]two three");
        cx.simulate_click(point(px(190.), px(24.)), Modifiers::none());
        assert_eq!(shown(&field, cx), "one two three|");
    }

    #[gpui::test]
    fn the_end_of_a_long_text_is_visible(cx: &mut TestAppContext) {
        let (field, cx) = open(cx);
        cx.simulate_input("short");
        let hidden = |cx: &VisualTestContext| {
            field.read_with(cx, |field, _| {
                let (line, bounds) = field.line.as_ref().unwrap();
                let cursor = bounds.left() + line.x_for_index(field.end);
                (bounds.left(), cursor, bounds.size.width)
            })
        };
        let (left, ..) = hidden(cx);
        assert!(left > px(0.));
        cx.simulate_input(&" and long".repeat(9));
        let (start, cursor, width) = hidden(cx);
        assert!(start < px(0.));
        assert_eq!(cursor, left + width - px(2.));
        cx.simulate_keystrokes("home");
        assert_eq!(hidden(cx).0, left);
    }

    #[gpui::test]
    fn input_methods_change_letters_before_they_are_final(cx: &mut TestAppContext) {
        let (field, cx) = open(cx);
        cx.simulate_input("a😀b");
        let input =
            |cx: &mut VisualTestContext,
             change: &mut dyn FnMut(&mut Field, &mut Window, &mut Context<Field>)| {
                cx.update(|window, cx| field.update(cx, |field, cx| change(field, window, cx)));
                cx.run_until_parked();
            };
        input(cx, &mut |field, window, cx| {
            // The face counts twice.
            let mut actual = None;
            let text = field.text_for_range(1..3, &mut actual, window, cx);
            assert_eq!((text.as_deref(), actual), (Some("😀"), Some(1..3)));
            let text = field.text_for_range(2..99, &mut None, window, cx);
            assert_eq!(text.as_deref(), Some("b"));
            field.replace_and_mark_text_in_range(None, "にほ", Some(1..2), window, cx);
        });
        assert_eq!(shown(&field, cx), "a😀bに[ほ>");
        input(cx, &mut |field, window, cx| {
            assert_eq!(field.marked_text_range(window, cx), Some(4..6));
            let selected = field.selected_text_range(false, window, cx).unwrap();
            assert_eq!((selected.range, selected.reversed), (5..6, false));
            field.replace_and_mark_text_in_range(None, "にほ", Some(0..1), window, cx);
            let selected = field.selected_text_range(false, window, cx).unwrap();
            assert_eq!((selected.range, selected.reversed), (4..5, false));
            // The next letters replace the ones that were not final.
            field.replace_and_mark_text_in_range(None, "日本", None, window, cx);
        });
        assert_eq!(shown(&field, cx), "a😀b日本|");
        input(cx, &mut |field, window, cx| {
            field.replace_text_in_range(None, "日本語", window, cx);
            assert_eq!(field.marked_text_range(window, cx), None);
            let selected = field.selected_text_range(false, window, cx).unwrap();
            assert_eq!((selected.range, selected.reversed), (7..7, false));
            field.replace_text_in_range(Some(0..1), "x", window, cx);
        });
        assert_eq!(shown(&field, cx), "x|😀b日本語");
        input(cx, &mut |field, window, cx| {
            field.replace_and_mark_text_in_range(None, "y", None, window, cx);
            field.unmark_text(window, cx);
            assert_eq!(field.marked_text_range(window, cx), None);
            field.replace_and_mark_text_in_range(None, "", None, window, cx);
            assert_eq!(field.marked_text_range(window, cx), None);
        });
        cx.simulate_keystrokes("shift-left");
        input(cx, &mut |field, window, cx| {
            let selected = field.selected_text_range(false, window, cx).unwrap();
            assert_eq!((selected.range, selected.reversed), (1..2, true));
            let (line, bounds) = field.line.clone().unwrap();
            let (letter, cursor) = field.marks(&line, bounds);
            let letter = letter.unwrap();
            assert_eq!(
                (letter.origin, letter.size.height),
                (cursor.origin, bounds.size.height)
            );
            assert_eq!(letter.right(), bounds.left() + line.x_for_index(2));
            assert_eq!(cursor.left(), bounds.left() + line.x_for_index(1));
            assert_eq!(cursor.size, size(px(2.), bounds.size.height));
            let visible = Bounds::new(bounds.origin + point(px(50.), px(0.)), bounds.size);
            let place = field.bounds_for_range(1..2, visible, window, cx).unwrap();
            assert_eq!(place.left(), bounds.left() + line.x_for_index(1));
            assert_eq!(place.right(), bounds.left() + line.x_for_index(2));
            assert_eq!(
                (place.top(), place.bottom()),
                (bounds.top(), bounds.bottom())
            );
            let index = field.character_index_for_point(place.origin, window, cx);
            assert_eq!(index, Some(1));
            // A click can come before the new text is drawn.
            field.text = "語".into();
            let index = field.character_index_for_point(place.top_right(), window, cx);
            assert_eq!(index, Some(0));
            field.end = field.start;
            assert_eq!(field.marks(&line, bounds).0, None);
            field.line = None;
            assert_eq!(field.bounds_for_range(0..1, bounds, window, cx), None);
            assert_eq!(
                field.character_index_for_point(place.origin, window, cx),
                Some(0)
            );
        });
    }

    #[gpui::test]
    fn it_starts_again(cx: &mut TestAppContext) {
        let (field, cx) = open(cx);
        cx.simulate_input("one");
        field.update(cx, |field, cx| field.reset("Other words", cx));
        cx.run_until_parked();
        assert_eq!(shown(&field, cx), "|");
        field.read_with(cx, |field, _| {
            let (line, _) = field.line.as_ref().unwrap();
            assert_eq!(line.text.as_ref(), "Other words");
        });
    }

    #[gpui::test]
    fn letters_that_are_not_final_are_underlined(cx: &mut TestAppContext) {
        let (field, cx) = open(cx);
        let parts = |cx: &mut VisualTestContext| {
            cx.update(|window, cx| {
                let theme = Theme::of(window.appearance());
                let field = field.read(cx);
                let (text, runs) = field.parts(theme, &window.text_style().font());
                let color = |run: &TextRun| run.color == theme.muted.into();
                let runs = runs
                    .iter()
                    .map(|run| (run.len, run.underline.is_some(), color(run)));
                (text.to_string(), runs.collect::<Vec<_>>())
            })
        };
        assert_eq!(parts(cx), ("Words".into(), vec![(5, false, true)]));
        cx.simulate_input("abcd");
        assert_eq!(parts(cx), ("abcd".into(), vec![(4, false, false)]));
        field.update(cx, |field, _| field.marked = Some(1..3));
        let expected = vec![(1, false, false), (2, true, false), (1, false, false)];
        assert_eq!(parts(cx), ("abcd".into(), expected));
        // The name is never underlined.
        field.update(cx, |field, _| field.text.clear());
        assert_eq!(parts(cx), ("Words".into(), vec![(5, false, true)]));
    }
}
