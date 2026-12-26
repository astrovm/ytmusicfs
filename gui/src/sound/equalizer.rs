//! The ten sliders of the equalizer, and what they do to the sound.

use std::f64::consts::TAU;

use serde::{Deserialize, Serialize};

use super::Frame;

pub const BANDS: usize = 10;
/// The middle of what each slider changes, in Hz.
pub const FREQUENCIES: [f64; BANDS] = [
    60., 170., 310., 600., 1000., 3000., 6000., 12_000., 14_000., 16_000.,
];
/// How far each slider goes up and down, in decibels.
pub const LIMIT: f32 = 12.;
/// How wide the part is that a slider changes. A larger number makes it narrower.
const QUALITY: f64 = 1.2;

/// Where the sliders are, in decibels.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Sliders {
    pub preamp: f32,
    pub bands: [f32; BANDS],
}

impl Sliders {
    /// Values from a file can be anything.
    #[must_use]
    pub fn valid(self) -> Self {
        let valid = |value: f32| {
            if value.is_finite() {
                value.clamp(-LIMIT, LIMIT)
            } else {
                0.
            }
        };
        Self {
            preamp: valid(self.preamp),
            bands: self.bands.map(valid),
        }
    }
}

/// The presets that came with Winamp, on its scale: 1 is all the way down, 33 the middle and 64
/// all the way up.
const PRESETS: [(&str, [u8; BANDS]); 17] = [
    ("Classical", [33, 33, 33, 33, 33, 33, 20, 20, 20, 16]),
    ("Club", [33, 33, 38, 42, 42, 42, 38, 33, 33, 33]),
    ("Dance", [48, 44, 36, 32, 32, 22, 20, 20, 32, 32]),
    ("Full Bass", [48, 48, 48, 42, 35, 25, 18, 15, 14, 14]),
    (
        "Full Bass & Treble",
        [44, 42, 33, 20, 24, 35, 46, 50, 52, 52],
    ),
    ("Full Treble", [16, 16, 16, 25, 37, 50, 58, 58, 58, 60]),
    (
        "Laptop speakers/headphones",
        [40, 50, 41, 26, 28, 35, 40, 48, 53, 56],
    ),
    ("Large hall", [49, 49, 42, 42, 33, 24, 24, 24, 33, 33]),
    ("Live", [24, 33, 39, 41, 42, 42, 39, 37, 37, 36]),
    ("Party", [44, 44, 33, 33, 33, 33, 33, 33, 44, 44]),
    ("Pop", [29, 40, 44, 45, 41, 30, 28, 28, 29, 29]),
    ("Reggae", [33, 33, 31, 22, 33, 43, 43, 33, 33, 33]),
    ("Rock", [45, 40, 23, 19, 26, 39, 47, 50, 50, 50]),
    ("Ska", [28, 24, 25, 31, 39, 42, 47, 48, 50, 48]),
    ("Soft", [40, 35, 30, 28, 30, 39, 46, 48, 50, 52]),
    ("Soft Rock", [39, 39, 36, 31, 25, 23, 26, 31, 37, 47]),
    ("Techno", [45, 42, 33, 23, 24, 33, 45, 48, 48, 47]),
];

pub fn presets() -> impl Iterator<Item = (&'static str, Sliders)> {
    PRESETS.into_iter().map(|(name, bands)| {
        let bands = bands.map(|value| (f32::from(value) - 33.) * LIMIT / 31.);
        (name, Sliders { preamp: 0., bands })
    })
}

/// Changes how loud the frequencies around one are, after the "Audio EQ Cookbook" of Robert
/// Bristow-Johnson.
#[derive(Clone, Copy, Default)]
struct Filter {
    /// For the last inputs and outputs.
    factors: [f64; 5],
    inputs: [[f64; 2]; 2],
    outputs: [[f64; 2]; 2],
}

impl Filter {
    fn set(&mut self, frequency: f64, decibels: f32, rate: u32) {
        let turn = TAU * frequency / f64::from(rate);
        let level = 10_f64.powf(f64::from(decibels) / 40.);
        let width = turn.sin() / (2. * QUALITY);
        let whole = 1. + width / level;
        let around = -2. * turn.cos();
        self.factors = [
            1. + width * level,
            around,
            1. - width * level,
            around,
            1. - width / level,
        ]
        .map(|factor| factor / whole);
    }

    fn change(&mut self, frame: [f64; 2]) -> [f64; 2] {
        let [now, last, before, last_out, before_out] = self.factors;
        let output = [0, 1].map(|ear| {
            now * frame[ear] + last * self.inputs[0][ear] + before * self.inputs[1][ear]
                - last_out * self.outputs[0][ear]
                - before_out * self.outputs[1][ear]
        });
        self.inputs = [frame, self.inputs[0]];
        self.outputs = [output, self.outputs[0]];
        output
    }
}

#[derive(Default)]
pub struct Equalizer {
    is_on: bool,
    sliders: Sliders,
    rate: u32,
    filters: [Filter; BANDS],
}

impl Equalizer {
    pub fn set(&mut self, is_on: bool, sliders: Sliders) {
        (self.is_on, self.sliders) = (is_on, sliders);
        self.tune();
    }

    fn tune(&mut self) {
        let settings = FREQUENCIES.into_iter().zip(self.sliders.bands);
        for (filter, (frequency, decibels)) in self.filters.iter_mut().zip(settings) {
            filter.set(frequency, decibels, self.rate);
        }
    }

    /// Changes sound that has this many frames per second.
    pub fn change(&mut self, frames: &mut [Frame], rate: u32) {
        if self.rate != rate {
            self.rate = rate;
            self.filters = Default::default();
            self.tune();
        }
        if !self.is_on {
            return;
        }
        let preamp = 10_f64.powf(f64::from(self.sliders.preamp) / 20.);
        // The highest ones are not in sound with few frames per second. A filter needs a little
        // more than two frames for each wave.
        let audible = FREQUENCIES.map(|frequency| frequency * 2.1 < f64::from(rate));
        for frame in frames {
            let mut sound = frame.map(|sample| f64::from(sample) * preamp);
            for (filter, audible) in self.filters.iter_mut().zip(audible) {
                if audible {
                    sound = filter.change(sound);
                }
            }
            *frame = sound.map(|sample| sample as f32);
        }
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    const RATE: u32 = 44_100;

    /// How much louder a tone gets, in decibels.
    fn gain(equalizer: &mut Equalizer, frequency: f64, rate: u32) -> f64 {
        let step = TAU * frequency / f64::from(rate);
        let mut frames: Vec<_> = (0..rate)
            .map(|index| [(f64::from(index) * step).sin() as f32 * 0.1, 0.])
            .collect();
        equalizer.change(&mut frames, rate);
        assert!(frames.iter().all(|frame| frame[1] == 0.));
        let late = &frames[frames.len() / 2..];
        let loudest = late.iter().map(|frame| frame[0]).fold(0., f32::max);
        20. * (f64::from(loudest) / 0.1).log10()
    }

    fn with(change: impl Fn(&mut Sliders)) -> Equalizer {
        let mut sliders = Sliders::default();
        change(&mut sliders);
        let mut equalizer = Equalizer::default();
        equalizer.set(true, sliders);
        equalizer
    }

    #[test]
    fn each_slider_changes_its_own_part() {
        for (band, frequency) in FREQUENCIES.into_iter().enumerate() {
            for decibels in [12., -12.] {
                let mut equalizer = with(|sliders| sliders.bands[band] = decibels);
                let gain_here = gain(&mut equalizer, frequency, RATE);
                assert!(
                    (gain_here - f64::from(decibels)).abs() < 0.2,
                    "{band} {gain_here}"
                );
                let far = if band < 5 { 12_000. } else { 170. };
                assert!(gain(&mut equalizer, far, RATE).abs() < 0.6, "{band}");
            }
        }
    }

    #[test]
    fn a_slider_also_changes_what_is_near() {
        let mut equalizer = with(|sliders| sliders.bands[4] = 12.);
        // Where a filter of this quality has half of its effect.
        let half = 1. / (2. * QUALITY);
        let edge = half.mul_add(half, 1.).sqrt();
        for frequency in [1000. * (edge - half), 1000. * (edge + half)] {
            let gain = gain(&mut equalizer, frequency, RATE);
            assert!((gain - 6.).abs() < 0.2, "{frequency} {gain}");
        }
    }

    #[test]
    fn the_preamp_changes_everything() {
        let mut equalizer = with(|sliders| sliders.preamp = 6.);
        for frequency in [100., 1000., 10_000.] {
            assert!((gain(&mut equalizer, frequency, RATE) - 6.).abs() < 0.1);
        }
        equalizer.set(
            false,
            Sliders {
                preamp: 6.,
                bands: [12.; BANDS],
            },
        );
        assert!(gain(&mut equalizer, 1000., RATE).abs() < 0.01);
    }

    #[test]
    fn the_rate_can_change() {
        let mut equalizer = with(|sliders| sliders.bands[4] = 12.);
        for rate in [44_100, 48_000, 22_050] {
            assert!(
                (gain(&mut equalizer, 1000., rate) - 12.).abs() < 0.2,
                "{rate}"
            );
        }
        // These are not in the sound, and would make it explode.
        let mut equalizer = with(|sliders| sliders.bands[7..].fill(12.));
        assert!(gain(&mut equalizer, 1000., 22_050).abs() < 0.01);
        // Just at the limit.
        assert!(gain(&mut equalizer, 16_000., 33_600).abs() < 6.);
        assert!(gain(&mut equalizer, 16_000., 33_601) > 11.);
    }

    #[test]
    fn presets_use_the_scale_of_winamp() {
        let presets: Vec<_> = presets().collect();
        assert_eq!(presets.len(), 17);
        assert!(presets.is_sorted_by_key(|(name, _)| *name));
        let (name, classical) = presets[0];
        assert_eq!((name, classical.preamp), ("Classical", 0.));
        assert_eq!(classical.bands[..6], [0.; 6]);
        assert!((classical.bands[9] + 6.58).abs() < 0.01);
        for (name, sliders) in presets {
            assert_eq!(sliders, sliders.valid(), "{name}");
        }
    }

    #[test]
    fn strange_values_become_valid() {
        let mut sliders = Sliders {
            preamp: 50.,
            bands: [3.; BANDS],
        };
        sliders.bands[1] = f32::NAN;
        sliders.bands[2] = -13.;
        let valid = sliders.valid();
        assert_eq!(
            (valid.preamp, valid.bands[..4].to_vec()),
            (12., vec![3., 0., -12., 3.])
        );
    }
}
