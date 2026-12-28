//! Pictures made of whole pixels.

use std::io::Cursor;
use std::sync::Arc;

use gpui::RenderImage;
use image::{Frame, ImageBuffer, ImageFormat, ImageReader, Limits, Rgba};

/// Blue, green, red and opacity, the order that GPUI wants.
pub type Color = [u8; 4];

pub const CLEAR: Color = [0; 4];

#[must_use]
pub const fn rgb(red: u8, green: u8, blue: u8) -> Color {
    [blue, green, red, 255]
}

/// Sheets are smaller than this. Anything else is broken, or wants to fill the memory.
const LARGEST: u32 = 2048;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rect {
    pub x: i32,
    pub y: i32,
    pub width: i32,
    pub height: i32,
}

impl Rect {
    #[must_use]
    pub const fn new(x: i32, y: i32, width: i32, height: i32) -> Self {
        Self {
            x,
            y,
            width,
            height,
        }
    }

    #[must_use]
    pub const fn right(self) -> i32 {
        self.x + self.width
    }

    #[must_use]
    pub const fn bottom(self) -> i32 {
        self.y + self.height
    }

    #[must_use]
    pub fn contains(self, (x, y): (i32, i32)) -> bool {
        (self.x..self.right()).contains(&x) && (self.y..self.bottom()).contains(&y)
    }

    /// What both have in common, which can be nothing.
    fn common(self, other: Self) -> Self {
        let (x, y) = (self.x.max(other.x), self.y.max(other.y));
        let width = self.right().min(other.right()) - x;
        let height = self.bottom().min(other.bottom()) - y;
        Self::new(x, y, width.max(0), height.max(0))
    }

    const fn moved(self, x: i32, y: i32) -> Self {
        Self::new(self.x + x, self.y + y, self.width, self.height)
    }
}

/// A picture. What is drawn outside of it is ignored.
#[derive(Clone, PartialEq, Eq)]
pub struct Canvas {
    width: i32,
    height: i32,
    pixels: Vec<Color>,
}

impl Canvas {
    #[must_use]
    pub fn new(width: i32, height: i32) -> Self {
        let (width, height) = (width.max(0), height.max(0));
        Self {
            width,
            height,
            pixels: vec![CLEAR; (width * height) as usize],
        }
    }

    /// Reads a BMP or PNG file. Nothing in it is transparent.
    #[must_use]
    pub fn decode(file: &[u8]) -> Option<Self> {
        let mut reader = ImageReader::new(Cursor::new(file));
        let mut limits = Limits::default();
        limits.max_image_width = Some(LARGEST);
        limits.max_image_height = Some(LARGEST);
        reader.limits(limits);
        reader.set_format(if file.starts_with(b"BM") {
            ImageFormat::Bmp
        } else {
            ImageFormat::Png
        });
        let image = reader.decode().ok()?.into_rgb8();
        Some(Self {
            width: i32::try_from(image.width()).ok()?,
            height: i32::try_from(image.height()).ok()?,
            pixels: image
                .pixels()
                .map(|pixel| rgb(pixel[0], pixel[1], pixel[2]))
                .collect(),
        })
    }

    #[must_use]
    pub const fn width(&self) -> i32 {
        self.width
    }

    #[must_use]
    pub const fn height(&self) -> i32 {
        self.height
    }

    const fn whole(&self) -> Rect {
        Rect::new(0, 0, self.width, self.height)
    }

    #[must_use]
    pub fn get(&self, x: i32, y: i32) -> Option<Color> {
        let inside = self.whole().contains((x, y));
        inside.then(|| self.pixels[(y * self.width + x) as usize])
    }

    pub fn set(&mut self, x: i32, y: i32, color: Color) {
        if self.whole().contains((x, y)) {
            self.pixels[(y * self.width + x) as usize] = color;
        }
    }

    pub fn fill(&mut self, place: Rect, color: Color) {
        for (first, last) in self.rows(place) {
            self.pixels[first..last].fill(color);
        }
    }

    /// Where the pixels of each row of this place are.
    fn rows(&self, place: Rect) -> impl Iterator<Item = (usize, usize)> + use<> {
        let place = place.common(self.whole());
        let width = self.width;
        (place.y..place.bottom()).map(move |y| {
            let first = y * width + place.x;
            (first as usize, (first + place.width) as usize)
        })
    }

    /// Copies a part of another picture to this position.
    pub fn draw(&mut self, from: &Self, part: Rect, x: i32, y: i32) {
        let (right, down) = (x - part.x, y - part.y);
        let part = part.common(from.whole());
        let place = part.moved(right, down).common(self.whole());
        let part = place.moved(-right, -down);
        for (to, source) in self.rows(place).zip(from.rows(part)) {
            self.pixels[to.0..to.1].copy_from_slice(&from.pixels[source.0..source.1]);
        }
    }

    /// A picture where everything outside of these polygons is transparent. A point is inside
    /// when a line from it to the left crosses an odd number of edges.
    #[must_use]
    pub fn shape(width: i32, height: i32, polygons: &[Vec<(f32, f32)>]) -> Self {
        let mut shape = Self::new(width, height);
        let column = |x: f32| (x + 0.5).floor().clamp(0., width as f32) as i32;
        let rows = polygons
            .iter()
            .flat_map(|corners| (0..height).map(move |y| (corners, y)));
        for (corners, y) in rows {
            let middle = y as f32 + 0.5;
            let edges = corners.iter().zip(corners.iter().cycle().skip(1));
            let crossed = edges.filter(|(one, other)| (one.1 > middle) != (other.1 > middle));
            let places = crossed.map(|(one, other)| {
                one.0 + (middle - one.1) / (other.1 - one.1) * (other.0 - one.0)
            });
            let mut places: Vec<_> = places.map(column).collect();
            places.sort_unstable();
            for [left, right] in places.as_chunks().0 {
                shape.fill(Rect::new(*left, y, right - left, 1), rgb(0, 0, 0));
            }
        }
        shape
    }

    /// Makes everything transparent that is transparent in this shape.
    pub fn cut(&mut self, shape: &Self) {
        let columns = 0..self.width;
        for (x, y) in (0..self.height).flat_map(|y| columns.clone().map(move |x| (x, y))) {
            if shape.get(x, y).unwrap_or(CLEAR) == CLEAR {
                self.set(x, y, CLEAR);
            }
        }
    }

    /// Whether nothing can be seen.
    #[must_use]
    pub fn is_clear(&self) -> bool {
        self.pixels.iter().all(|pixel| *pixel == CLEAR)
    }

    /// The same picture in another size that is not smaller, for the graphics card. Edges stay
    /// hard, except inside of a pixel where two of the picture meet.
    #[must_use]
    pub fn render(&self, width: u32, height: u32) -> Arc<RenderImage> {
        let columns: Vec<_> = (0..width).map(|x| seen(x, width, self.width)).collect();
        // A row of the picture in its new width.
        let wide = |row: usize| -> Vec<Color> {
            let row = &self.pixels[row * self.width as usize..][..self.width as usize];
            let pixels = columns.iter();
            pixels
                .map(|(one, other, part)| mix(row[*one], row[*other], *part))
                .collect()
        };
        let mut bytes = Vec::with_capacity(width as usize * height as usize * 4);
        let mut last: Option<(usize, Vec<Color>)> = None;
        for y in 0..height {
            let (one, other, part) = seen(y, height, self.height);
            let above = match last.take() {
                Some((row, pixels)) if row == one => pixels,
                _ => wide(one),
            };
            if part == 0 {
                bytes.extend_from_slice(above.as_flattened());
                last = Some((one, above));
            } else {
                let below = wide(other);
                let pixels = above.iter().zip(&below);
                bytes.extend(pixels.flat_map(|(above, below)| mix(*above, *below, part)));
                last = Some((other, below));
            }
        }
        let buffer: Option<ImageBuffer<Rgba<u8>, _>> = ImageBuffer::from_raw(width, height, bytes);
        Arc::new(RenderImage::new([Frame::new(buffer.unwrap_or_default())]))
    }
}

/// A whole in [`seen`] and [`mix`].
const WHOLE: u32 = 256;

/// Which of `count` pixels are seen at this one of `wide`, at most two, and how much of the second.
fn seen(at: u32, wide: u32, count: i32) -> (usize, usize, u32) {
    let (count, wide) = (count as u64, u64::from(wide));
    // It covers this part of all, where each of the others is `wide` long.
    let (first, end) = (u64::from(at) * count, (u64::from(at) + 1) * count);
    let (one, other) = (first / wide, (end - 1) / wide);
    let part = if one == other {
        0
    } else {
        (end - other * wide) * u64::from(WHOLE) / count
    };
    (one as usize, other as usize, part as u32)
}

/// Two colors as one. What is transparent has no color.
fn mix(one: Color, other: Color, part: u32) -> Color {
    if part == 0 {
        return one;
    }
    let parts = [
        u32::from(one[3]) * (WHOLE - part),
        u32::from(other[3]) * part,
    ];
    let all = parts[0] + parts[1];
    if all < WHOLE {
        // Nobody can see so little.
        return CLEAR;
    }
    let mixed = |index: usize| {
        let sum = u32::from(one[index]) * parts[0] + u32::from(other[index]) * parts[1];
        ((sum + all / 2) / all) as u8
    };
    [mixed(0), mixed(1), mixed(2), (all / WHOLE) as u8]
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use image::{ImageBuffer, Rgb};

    pub const RED: Color = rgb(255, 0, 0);
    pub const BLUE: Color = rgb(0, 0, 255);

    /// A file with this picture.
    pub fn encoded(canvas: &Canvas, format: ImageFormat) -> Vec<u8> {
        let image = ImageBuffer::from_fn(canvas.width as u32, canvas.height as u32, |x, y| {
            let [blue, green, red, _] = canvas.get(x as i32, y as i32).unwrap();
            Rgb([red, green, blue])
        });
        let mut file = Cursor::new(Vec::new());
        image.write_to(&mut file, format).unwrap();
        file.into_inner()
    }

    /// Shows each color as a letter, and what is transparent as a point.
    fn letters(canvas: &Canvas) -> Vec<String> {
        let row = |y| {
            let letter = |x| match canvas.get(x, y).unwrap() {
                CLEAR => '.',
                RED => 'r',
                BLUE => 'b',
                _ => '?',
            };
            (0..canvas.width()).map(letter).collect()
        };
        (0..canvas.height()).map(row).collect()
    }

    #[test]
    fn a_rectangle_contains_its_first_pixel_and_not_the_one_after_its_last() {
        let place = Rect::new(2, 3, 4, 5);
        assert!(place.contains((2, 3)) && place.contains((5, 7)));
        for outside in [(1, 3), (2, 2), (6, 3), (2, 8)] {
            assert!(!place.contains(outside), "{outside:?}");
        }
    }

    #[test]
    fn what_is_outside_is_not_drawn() {
        let mut canvas = Canvas::new(4, 3);
        assert!(canvas.is_clear());
        canvas.fill(Rect::new(2, -5, 9, 7), RED);
        canvas.set(0, 2, BLUE);
        canvas.set(4, 0, BLUE);
        canvas.set(0, 3, BLUE);
        assert_eq!(letters(&canvas), ["..rr", "..rr", "b..."]);
        assert!(!canvas.is_clear());
        assert_eq!(canvas.get(-1, 0), None);

        let mut other = Canvas::new(3, 4);
        other.draw(&canvas, Rect::new(1, 1, 3, 9), -1, 2);
        assert_eq!(letters(&other), ["...", "...", "rr.", "..."]);
        other.draw(&canvas, Rect::new(-1, 1, 3, 2), 1, 0);
        assert_eq!(letters(&other), ["...", "..b", "rr.", "..."]);
        // Nothing is left of these.
        other.draw(&canvas, Rect::new(9, 9, 2, 2), 0, 0);
        other.fill(Rect::new(5, 5, -9, 1), RED);
        assert_eq!(letters(&other), ["...", "..b", "rr.", "..."]);
        assert!(Canvas::new(-1, 5).is_clear());
    }

    #[test]
    fn files_are_read() {
        let mut canvas = Canvas::new(3, 2);
        canvas.fill(Rect::new(0, 0, 3, 2), BLUE);
        canvas.set(1, 1, RED);
        for format in [ImageFormat::Bmp, ImageFormat::Png] {
            let read = Canvas::decode(&encoded(&canvas, format)).unwrap();
            assert_eq!(letters(&read), ["bbb", "brb"]);
        }
        assert!(Canvas::decode(b"BM and nothing else").is_none());
        let large = encoded(&Canvas::new(LARGEST as i32 + 1, 1), ImageFormat::Png);
        assert!(Canvas::decode(&large).is_none());
        let large = encoded(&Canvas::new(1, LARGEST as i32 + 1), ImageFormat::Bmp);
        assert!(Canvas::decode(&large).is_none());
        let fits = encoded(&Canvas::new(1, LARGEST as i32), ImageFormat::Bmp);
        assert!(Canvas::decode(&fits).is_some());
    }

    #[test]
    fn a_shape_cuts_the_rest_away() {
        let cut = |shape: &[Vec<(f32, f32)>]| {
            let mut canvas = Canvas::new(6, 4);
            canvas.fill(canvas.whole(), RED);
            canvas.cut(&Canvas::shape(6, 4, shape));
            letters(&canvas)
        };
        let square = vec![(1., 1.), (4., 1.), (4., 3.), (1., 3.)];
        assert_eq!(
            cut(std::slice::from_ref(&square)),
            ["......", ".rrr..", ".rrr..", "......"]
        );
        let slope = vec![(1.9, 0.), (6., 0.), (6., 4.1)];
        assert_eq!(
            cut(std::slice::from_ref(&slope)),
            ["..rrrr", "...rrr", "....rr", ".....r"]
        );
        assert_eq!(
            cut(&[square, slope]),
            ["..rrrr", ".rrrrr", ".rrrrr", ".....r"]
        );
        assert_eq!(cut(&[]), ["......"; 4]);
        // Two of its corners are in the middle of a row.
        let diamond = vec![(1., 1.5), (3., 0.), (5., 1.5), (3., 3.)];
        assert_eq!(cut(&[diamond]), ["..rr..", ".rrrr.", "..rr..", "......"]);
        // What goes around twice is a hole, and what is far away does no harm.
        let hole = [(2., 1.), (3., 1.), (3., 2.), (2., 2.), (2., 1.)];
        let ring = [(-9e9, 0.), (9e9, 0.), (9e9, 9e9), (-9e9, 9e9), (-9e9, 0.)];
        assert_eq!(
            cut(&[[ring.as_slice(), &hole].concat()]),
            ["rrrrrr", "rr.rrr", "rrrrrr", "rrrrrr"]
        );
        let mut large = Canvas::new(3, 1);
        large.fill(large.whole(), BLUE);
        large.cut(&Canvas::shape(2, 1, &[ring.to_vec()]));
        assert_eq!(letters(&large), ["bb."]);
    }

    #[test]
    fn a_larger_picture_keeps_its_pixels() {
        let mut canvas = Canvas::new(2, 1);
        canvas.set(0, 0, RED);
        canvas.set(1, 0, BLUE);
        let image = canvas.render(5, 2);
        assert_eq!((image.size(0).width.0, image.size(0).height.0), (5, 2));
        // Half of the third one belongs to each.
        let middle = [128, 0, 128, 255];
        let row = [RED, RED, middle, BLUE, BLUE].concat();
        assert_eq!(image.as_bytes(0).unwrap(), [row.clone(), row].concat());
        let image = canvas.render(6, 1);
        let row = [RED, RED, RED, BLUE, BLUE, BLUE].concat();
        assert_eq!(image.as_bytes(0).unwrap(), row);
    }

    /// Skins cut the corners of the windows, so what is transparent can be anywhere.
    #[test]
    fn what_is_transparent_can_be_drawn_in_any_size() {
        let mut canvas = Canvas::new(275, 116);
        canvas.fill(Rect::new(0, 0, 275, 116), RED);
        for (x, y) in (0..116).flat_map(|y| (0..275).map(move |x| (x, y))) {
            if (x * 7 + y * 5) % 11 < 4 {
                canvas.set(x, y, CLEAR);
            }
        }
        for quarter in 4..=48 {
            let image = canvas.render(275 * quarter / 4, 116 * quarter / 4);
            let pixels = image.as_bytes(0).unwrap().as_chunks::<4>().0;
            // No color comes from what is transparent.
            assert!(pixels.iter().all(|[blue, green, red, opacity]| {
                let color = if *opacity == 0 { 0 } else { 255 };
                (*blue, *green, *red) == (0, 0, color)
            }));
        }
        // Nobody can see less than this.
        assert_eq!(mix(RED, CLEAR, WHOLE - 2), [0, 0, 255, 1]);
        assert_eq!(mix(RED, CLEAR, WHOLE - 1), CLEAR);
        assert_eq!(mix([0, 0, 255, 1], CLEAR, 1), CLEAR);
        assert_eq!(mix([9, 9, 9, 1], [9, 9, 9, 1], 1), [9, 9, 9, 1]);
    }

    #[test]
    fn every_pixel_has_the_same_space() {
        let columns = |wide, count| -> Vec<_> {
            let columns = (0..wide).map(|at| seen(at, wide, count));
            columns.collect()
        };
        assert_eq!(columns(4, 2), [(0, 0, 0), (0, 0, 0), (1, 1, 0), (1, 1, 0)]);
        assert_eq!(columns(3, 2), [(0, 0, 0), (0, 1, 128), (1, 1, 0)]);
        assert_eq!(
            columns(5, 4),
            [(0, 0, 0), (0, 1, 192), (1, 2, 128), (2, 3, 64), (3, 3, 0)]
        );
        // In both directions, and also when a row is a part of two.
        let mut canvas = Canvas::new(1, 4);
        canvas.fill(canvas.whole(), RED);
        canvas.set(0, 1, BLUE);
        canvas.set(0, 3, CLEAR);
        let image = canvas.render(1, 5);
        let expected = [
            RED,
            [191, 0, 64, 255],
            [128, 0, 128, 255],
            // What is transparent takes away nothing of the color.
            [0, 0, 255, 191],
            CLEAR,
        ];
        assert_eq!(image.as_bytes(0).unwrap(), expected.concat());
        let image = canvas.render(1, 8);
        let expected = [RED, RED, BLUE, BLUE, RED, RED, CLEAR, CLEAR];
        assert_eq!(image.as_bytes(0).unwrap(), expected.concat());
        assert_eq!(mix(CLEAR, RED, 64), [0, 0, 255, 63]);
        assert_eq!(mix(RED, BLUE, 0), RED);
    }
}
