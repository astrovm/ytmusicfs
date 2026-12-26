//! The spectrum analyzer and the oscilloscope.

use std::sync::Arc;

use rustfft::num_complex::Complex;
use rustfft::{Fft, FftPlanner};

use super::Frame;

/// How many of the last frames are looked at.
pub const FRAMES: usize = 1024;
/// How high the picture is.
pub const HEIGHT: f32 = 16.;
/// The lowest and highest frequency of the picture, in Hz.
const RANGE: (f32, f32) = (45., 16_000.);
/// What is this many decibels quieter than the loudest possible sound does not show.
const DEPTH: f32 = 60.;
/// How far a bar falls from one picture to the next.
const FALL: f32 = 1.2;
/// How long the peak over a bar waits before it falls, and how much faster it gets.
const PEAK_WAIT: f32 = -0.6;
const PEAK_PULL: f32 = 0.05;

/// A bar of the spectrum analyzer.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Bar {
    pub height: f32,
    pub peak: f32,
    /// How fast the peak falls. Below zero it still waits.
    speed: f32,
}

pub struct Spectrum {
    transform: Arc<dyn Fft<f32>>,
    bars: Vec<Bar>,
}

impl Default for Spectrum {
    fn default() -> Self {
        Self {
            transform: FftPlanner::new().plan_fft_forward(FRAMES),
            bars: Vec::new(),
        }
    }
}

impl Spectrum {
    /// Looks at the last frames and returns this many bars.
    pub fn update(&mut self, frames: &[Frame], rate: u32, count: usize) -> &[Bar] {
        self.bars.resize(count, Bar::default());
        let mut sound: Vec<_> = (0..FRAMES)
            .map(|index| {
                let [left, right] = frames.get(index).copied().unwrap_or_default();
                // Fades both ends, which do not fit each other.
                let turn = std::f32::consts::TAU * index as f32 / FRAMES as f32;
                let fade = 0.5 - 0.5 * turn.cos();
                Complex::new(f32::midpoint(left, right) * fade, 0.)
            })
            .collect();
        self.transform.process(&mut sound);
        let edge = |bar: usize| {
            let (low, high) = RANGE;
            let frequency = low * (high / low).powf(bar as f32 / count as f32);
            frequency * FRAMES as f32 / rate.max(1) as f32
        };
        for (index, bar) in self.bars.iter_mut().enumerate() {
            let first = (edge(index) as usize).clamp(1, FRAMES / 2 - 1);
            let last = (edge(index + 1) as usize).clamp(first + 1, FRAMES / 2);
            let parts = sound[first..last].iter().map(|part| part.norm());
            // A pure tone at full volume has a quarter of the frames in its part.
            let loudest = parts.fold(0., f32::max) * 4. / FRAMES as f32;
            let decibels = 20. * loudest.max(f32::MIN_POSITIVE).log10();
            bar.rise((1. + decibels / DEPTH).clamp(0., 1.) * HEIGHT);
        }
        &self.bars
    }
}

impl Bar {
    fn rise(&mut self, height: f32) {
        self.height = height.max(self.height - FALL).max(0.);
        self.speed += PEAK_PULL;
        self.peak = (self.peak - self.speed.max(0.)).max(0.);
        if self.height >= self.peak {
            (self.peak, self.speed) = (self.height, PEAK_WAIT);
        }
    }
}

/// How far down the line of the oscilloscope is in each column: 0 is the top.
pub fn wave(frames: &[Frame], columns: usize) -> Vec<usize> {
    let middle = HEIGHT / 2.;
    (0..columns)
        .map(|column| {
            // Enough to see the shape of the sound.
            let index = column * FRAMES / 2 / columns;
            let [left, right] = frames.get(index).copied().unwrap_or_default();
            let height = middle - f32::midpoint(left, right) * middle;
            height.clamp(0., HEIGHT - 1.) as usize
        })
        .collect()
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
impl Bar {
    /// A bar that does not move.
    pub const fn at(height: f32, peak: f32) -> Self {
        Self {
            height,
            peak,
            speed: 0.,
        }
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    fn tone(frequency: f32, volume: f32) -> Vec<Frame> {
        (0..FRAMES)
            .map(|index| {
                let turn = std::f32::consts::TAU * frequency * index as f32 / 44_100.;
                [turn.sin() * volume; 2]
            })
            .collect()
    }

    fn highest(bars: &[Bar]) -> usize {
        let heights = bars.iter().map(|bar| bar.height).enumerate();
        heights.max_by(|a, b| a.1.total_cmp(&b.1)).unwrap().0
    }

    #[test]
    fn a_tone_shows_where_it_is() {
        let mut last = None;
        for frequency in [60., 300., 1000., 5000., 15_000.] {
            let mut spectrum = Spectrum::default();
            let bars = spectrum.update(&tone(frequency, 1.), 44_100, 19);
            assert_eq!(bars.len(), 19);
            let place = highest(bars);
            assert!(last < Some(place), "{frequency}: {place}");
            last = Some(place);
            assert!(bars[place].height > 14., "{frequency}: {:?}", bars[place]);
            let far = (place + 9) % 19;
            assert!(bars[far].height < 6., "{frequency}: {:?}", bars[far]);
        }
        assert_eq!(last, Some(18));
    }

    #[test]
    fn many_bars_share_the_low_frequencies() {
        let mut spectrum = Spectrum::default();
        let bars = spectrum.update(&tone(60., 1.), 44_100, 75);
        assert!(bars[..5].iter().all(|bar| bar.height > 10.), "{bars:?}");
    }

    #[test]
    fn quieter_sounds_are_lower() {
        let height = |volume| {
            let mut spectrum = Spectrum::default();
            let bars = spectrum.update(&tone(1000., volume), 44_100, 19);
            bars[highest(bars)].height
        };
        // Twenty decibels are a third of the height.
        assert!((height(1.) - height(0.1) - HEIGHT / 3.).abs() < 0.1);
        assert_eq!(height(0.), 0.);
        // The rate moves everything.
        let mut spectrum = Spectrum::default();
        let fast = highest(spectrum.update(&tone(1000., 1.), 96_000, 19));
        let mut spectrum = Spectrum::default();
        assert!(fast > highest(spectrum.update(&tone(1000., 1.), 44_100, 19)));
        // Nothing has played yet.
        assert_eq!(spectrum.update(&[], 0, 75).len(), 75);
    }

    #[test]
    fn bars_fall_slowly_and_peaks_wait() {
        let mut bar = Bar::default();
        bar.rise(10.);
        assert_eq!((bar.height, bar.peak), (10., 10.));
        bar.rise(0.);
        assert!((bar.height - 8.8).abs() < 0.001);
        assert_eq!(bar.peak, 10.);
        bar.rise(9.);
        assert_eq!(bar.height, 9.);
        for _ in 0..10 {
            bar.rise(0.);
        }
        assert_eq!((bar.height, bar.peak), (0., 10.));
        let mut last = (bar.peak, 0.);
        for _ in 0..10 {
            bar.rise(0.);
            // Faster and faster.
            assert!(last.0 - bar.peak > last.1, "{last:?} {bar:?}");
            last = (bar.peak, last.0 - bar.peak);
        }
        for _ in 0..30 {
            bar.rise(0.);
        }
        assert_eq!(bar.peak, 0.);
        bar.rise(3.);
        assert_eq!(bar.peak, 3.);
    }

    #[test]
    fn the_wave_has_the_shape_of_the_sound() {
        let frames = |value: f32| vec![[value; 2]; FRAMES];
        assert_eq!(wave(&frames(0.), 75), [8; 75]);
        assert_eq!(wave(&frames(1.), 4), [0; 4]);
        assert_eq!(wave(&frames(-1.), 4), [15; 4]);
        assert_eq!(wave(&[[0.5, 0.]], 2), [6, 8]);
        assert_eq!(wave(&[], 3), [8; 3]);
        let mut step = frames(0.);
        step[256..].fill([1.; 2]);
        assert_eq!(wave(&step, 4), [8, 8, 0, 0]);
    }
}
