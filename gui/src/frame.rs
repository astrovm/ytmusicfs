//! The title bar and the edges, for desktops that leave them to each program, such as GNOME.

use gpui::{
    Bounds, CursorStyle, Decorations, HitboxBehavior, MouseButton, Pixels, Point, ResizeEdge, Role,
    Size, Tiling, Window, canvas, div, prelude::*, px,
};

use crate::theme::Theme;
use crate::widgets::button;

/// How close to the edge of the window the pointer resizes it.
const EDGE: Pixels = px(6.);

/// Finds the edge or corner at a position, except where the window touches something else.
fn edge(position: Point<Pixels>, size: Size<Pixels>, tiling: Tiling) -> Option<ResizeEdge> {
    let left = !tiling.left && position.x < EDGE;
    let right = !tiling.right && position.x > size.width - EDGE;
    let top = !tiling.top && position.y < EDGE;
    let bottom = !tiling.bottom && position.y > size.height - EDGE;
    match (left, right, top, bottom) {
        (true, _, true, _) => Some(ResizeEdge::TopLeft),
        (true, _, _, true) => Some(ResizeEdge::BottomLeft),
        (_, true, true, _) => Some(ResizeEdge::TopRight),
        (_, true, _, true) => Some(ResizeEdge::BottomRight),
        (true, ..) => Some(ResizeEdge::Left),
        (_, true, ..) => Some(ResizeEdge::Right),
        (_, _, true, _) => Some(ResizeEdge::Top),
        (.., true) => Some(ResizeEdge::Bottom),
        _ => None,
    }
}

const fn cursor(edge: ResizeEdge) -> CursorStyle {
    match edge {
        ResizeEdge::Top | ResizeEdge::Bottom => CursorStyle::ResizeUpDown,
        ResizeEdge::Left | ResizeEdge::Right => CursorStyle::ResizeLeftRight,
        ResizeEdge::TopLeft | ResizeEdge::BottomRight => CursorStyle::ResizeUpLeftDownRight,
        ResizeEdge::TopRight | ResizeEdge::BottomLeft => CursorStyle::ResizeUpRightDownLeft,
    }
}

/// Puts a frame with this title around the window when the desktop does not.
pub fn around(
    name: &'static str,
    body: impl IntoElement,
    theme: Theme,
    window: &mut Window,
) -> gpui::Div {
    let Decorations::Client { tiling } = window.window_decorations() else {
        return div().size_full().child(body);
    };
    window.set_client_inset(px(0.));
    let title = div()
        .id("title-bar")
        .debug_selector(|| "title-bar".into())
        .role(Role::TitleBar)
        .aria_label(name)
        .flex()
        .flex_none()
        .items_center()
        .justify_between()
        .pl_4()
        .pr_2()
        .pt_2()
        .bg(theme.background)
        .text_color(theme.text)
        .child(name)
        .on_mouse_down(MouseButton::Left, |_, window, _| window.start_window_move())
        .child(
            button(
                "close",
                "Close",
                false,
                theme,
                Some(Box::new(|_, window, _| window.remove_window())),
            )
            // Pressing it must not move the window.
            .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation()),
        );
    let edges = canvas(
        |_, window, _| {
            let whole = Bounds::new(Point::default(), window.viewport_size());
            window.insert_hitbox(whole, HitboxBehavior::Normal)
        },
        move |_, hitbox, window, _| {
            let edge = edge(window.mouse_position(), window.viewport_size(), tiling);
            if let Some(edge) = edge {
                window.set_cursor_style(cursor(edge), &hitbox);
            }
        },
    );
    div()
        .size_full()
        .flex()
        .flex_col()
        .border_1()
        .border_color(theme.border)
        .bg(theme.background)
        .child(title)
        .child(div().flex_1().min_h_0().child(body))
        .child(edges.absolute().left(px(0.)).top(px(0.)).size_full())
        .on_mouse_move(|_, window, _| window.refresh())
        .capture_any_mouse_down(move |event, window, cx| {
            let edge = edge(event.position, window.viewport_size(), tiling);
            if let Some(edge) = edge.filter(|_| event.button == MouseButton::Left) {
                window.start_window_resize(edge);
                cx.stop_propagation();
            }
        })
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use gpui::{
        Context, Modifiers, MouseMoveEvent, Render, TestAppContext, VisualTestContext,
        WindowAppearance, point, size,
    };

    /// Gives a window its own frame, and the keyboard to the button there.
    pub fn focus_the_frame(cx: &mut VisualTestContext) {
        let window = cx.update(|window, _| window.window_handle());
        let tiling = Tiling::default();
        cx.simulate_window_decorations_change(window, Decorations::Client { tiling });
        cx.update(|window, _| window.refresh());
        cx.run_until_parked();
        let close = cx.debug_bounds("Close").unwrap().center();
        // The left one closes the window.
        cx.simulate_mouse_down(close, MouseButton::Right, Modifiers::none());
        cx.simulate_mouse_up(close, MouseButton::Right, Modifiers::none());
    }

    struct Body {
        presses: usize,
    }

    impl Render for Body {
        fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
            let body = div()
                .id("body")
                .debug_selector(|| "body".into())
                .size_full()
                .on_click(cx.listener(|this, _, _, _| this.presses += 1));
            around("Title", body, Theme::of(WindowAppearance::Light), window)
        }
    }

    fn open(
        decorations: Decorations,
        cx: &mut TestAppContext,
    ) -> (gpui::Entity<Body>, &mut VisualTestContext) {
        let (body, cx) = cx.add_window_view(|_, _| Body { presses: 0 });
        let window = cx.update(|window, _| window.window_handle());
        cx.simulate_window_decorations_change(window, decorations);
        cx.simulate_resize(size(px(400.), px(300.)));
        cx.run_until_parked();
        (body, cx)
    }

    #[gpui::test]
    fn the_desktop_can_draw_the_frame(cx: &mut TestAppContext) {
        let (body, cx) = open(Decorations::Server, cx);
        let place = cx.debug_bounds("body").unwrap();
        assert_eq!(place.size, size(px(400.), px(300.)));
        assert_eq!(cx.debug_bounds("title-bar"), None);
        cx.simulate_click(point(px(1.), px(1.)), Modifiers::none());
        assert_eq!(body.read_with(cx, |body, _| body.presses), 1);
    }

    #[gpui::test]
    fn a_window_can_draw_its_own_frame(cx: &mut TestAppContext) {
        let tiling = Tiling::default();
        let (body, cx) = open(Decorations::Client { tiling }, cx);
        let title = cx.debug_bounds("title-bar").unwrap();
        let place = cx.debug_bounds("body").unwrap();
        assert_eq!(place.top(), title.bottom());
        assert_eq!((title.left(), title.right()), (px(1.), px(399.)));
        assert_eq!(place.bottom(), px(299.));
        cx.simulate_click(place.center(), Modifiers::none());
        assert_eq!(body.read_with(cx, |body, _| body.presses), 1);
        // At the edge, the window changes its size instead.
        let edge = point(px(2.), place.center().y);
        cx.simulate_event(MouseMoveEvent {
            position: edge,
            ..MouseMoveEvent::default()
        });
        cx.simulate_click(edge, Modifiers::none());
        assert_eq!(body.read_with(cx, |body, _| body.presses), 1);
        // Another button does not.
        cx.simulate_mouse_down(edge, MouseButton::Right, Modifiers::none());
        // This moves the window otherwise, which a test window cannot do.
        let close = cx.debug_bounds("Close").unwrap();
        cx.simulate_click(close.center(), Modifiers::none());
    }

    #[gpui::test]
    #[should_panic(expected = "not implemented")]
    fn the_title_bar_moves_the_window(cx: &mut TestAppContext) {
        let tiling = Tiling::default();
        let (_, cx) = open(Decorations::Client { tiling }, cx);
        let title = cx.debug_bounds("title-bar").unwrap();
        // The test window says that it cannot move.
        cx.simulate_mouse_down(title.center(), MouseButton::Left, Modifiers::none());
    }

    #[test]
    fn each_edge_resizes_unless_it_touches_something() {
        use ResizeEdge::{Bottom, BottomLeft, BottomRight, Left, Right, Top, TopLeft, TopRight};
        let window = size(px(100.), px(100.));
        let at = |x: f32, y: f32, tiling| edge(point(px(x), px(y)), window, tiling);
        for (x, y, expected) in [
            (0., 0., Some(TopLeft)),
            (50., 5.9, Some(Top)),
            (100., 0., Some(TopRight)),
            (5.9, 50., Some(Left)),
            (94.1, 50., Some(Right)),
            (0., 100., Some(BottomLeft)),
            (50., 94.1, Some(Bottom)),
            (100., 100., Some(BottomRight)),
            (6., 6., None),
            (94., 94., None),
        ] {
            assert_eq!(at(x, y, Tiling::default()), expected, "{x} {y}");
            assert_eq!(at(x, y, Tiling::tiled()), None);
        }
        let left = Tiling {
            left: true,
            ..Tiling::default()
        };
        assert_eq!(at(0., 0., left), Some(Top));
    }

    #[test]
    fn the_pointer_shows_the_direction() {
        for (edge, expected) in [
            (ResizeEdge::Top, CursorStyle::ResizeUpDown),
            (ResizeEdge::Bottom, CursorStyle::ResizeUpDown),
            (ResizeEdge::Left, CursorStyle::ResizeLeftRight),
            (ResizeEdge::Right, CursorStyle::ResizeLeftRight),
            (ResizeEdge::TopLeft, CursorStyle::ResizeUpLeftDownRight),
            (ResizeEdge::BottomRight, CursorStyle::ResizeUpLeftDownRight),
            (ResizeEdge::TopRight, CursorStyle::ResizeUpRightDownLeft),
            (ResizeEdge::BottomLeft, CursorStyle::ResizeUpRightDownLeft),
        ] {
            assert_eq!(cursor(edge), expected);
        }
    }
}
