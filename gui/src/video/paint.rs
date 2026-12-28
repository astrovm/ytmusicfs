//! Turns the pictures of a video into those of a window.

use re_rav1d::dav1d::{Picture as Frame, PixelLayout, PlanarImageComponent as Plane};

use crate::visual::show::Picture;

/// Two pixels beside each other share their color, and so do two rows.
const SHARED: usize = 2;

/// Makes a picture for the window, or nothing when the video has other pixels than those of
/// YouTube.
pub fn paint(frame: &Frame) -> Option<Picture> {
    if frame.pixel_layout() != PixelLayout::I420 {
        return None;
    }
    let (width, height) = (frame.width(), frame.height());
    let row_size = width as usize;
    let planes = [Plane::Y, Plane::U, Plane::V].map(|plane| frame.plane(plane));
    let strides = [Plane::Y, Plane::U].map(|plane| frame.stride(plane) as usize);
    let mut pixels = vec![0; row_size * height as usize * 4];
    let rows = pixels.chunks_exact_mut(row_size * 4);
    let light = planes[0].chunks(strides[0]);
    for (number, (row, light)) in rows.zip(light).enumerate() {
        let start = number / SHARED * strides[1];
        let colors = [1, 2].map(|plane: usize| &planes[plane][start..]);
        paint_row(row, light, colors);
    }
    Some(Picture {
        width,
        height,
        pixels,
        name: "",
    })
}

/// The colors of BT.709, which all videos of YouTube have. The numbers are parts of 256.
fn paint_row(row: &mut [u8], light: &[u8], [blue, red]: [&[u8]; 2]) {
    let part = |sum: i32| ((sum + 128) >> 8).clamp(0, 255) as u8;
    let (pixels, _) = row.as_chunks_mut::<4>();
    for (number, (pixel, light)) in pixels.iter_mut().zip(light).enumerate() {
        let light = (i32::from(*light) - 16) * 298;
        let [blue, red] = [blue, red].map(|plane| i32::from(plane[number / SHARED]) - 128);
        *pixel = [
            part(light + 541 * blue),
            part(light - 55 * blue - 136 * red),
            part(light + 459 * red),
            255,
        ];
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    #[test]
    fn dark_and_light_and_colors_are_right() {
        let paint = |light: u8, blue: u8, red: u8| {
            let mut row = [0; 4];
            paint_row(&mut row, &[light], [&[blue], &[red]]);
            let [blue, green, red, alpha] = row;
            assert_eq!(alpha, 255);
            [red, green, blue]
        };
        assert_eq!(paint(16, 128, 128), [0; 3]);
        assert_eq!(paint(235, 128, 128), [255; 3]);
        assert_eq!(paint(126, 128, 128), [128; 3]);
        // There is nothing darker or lighter.
        assert_eq!(paint(0, 128, 128), [0; 3]);
        assert_eq!(paint(255, 128, 128), [255; 3]);
        assert_eq!(paint(63, 102, 240), [255, 1, 0]);
        assert_eq!(paint(173, 42, 26), [0, 255, 1]);
        assert_eq!(paint(32, 240, 118), [1, 0, 255]);
    }

    #[test]
    fn two_pixels_share_a_color() {
        let mut row = [0; 5 * 4];
        paint_row(&mut row, &[126; 5], [&[128, 240, 128], &[128, 128, 240]]);
        let (pixels, _) = row.as_chunks::<4>();
        assert_eq!(pixels[0], pixels[1]);
        assert_eq!(pixels[2], pixels[3]);
        assert_eq!(pixels[0], [128, 128, 128, 255]);
        assert_eq!(pixels[2][0], 255);
        assert_eq!(pixels[4][2], 255);
    }
}
