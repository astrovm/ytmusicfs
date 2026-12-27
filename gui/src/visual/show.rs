//! Draws one preset after the other.

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use include_dir::{Dir, File, include_dir};
use milkdrop::Milkdrop;
use tempfile::TempDir;

use crate::sound::{Frame, lock};

static PRESETS: Dir = include_dir!("$CARGO_MANIFEST_DIR/assets/milkdrop");
static TEXTURES: Dir = include_dir!("$CARGO_MANIFEST_DIR/assets/milkdrop-textures");

/// The textures of the newest show, as files.
static FILES: Mutex<Weak<TempDir>> = Mutex::new(Weak::new());

/// The largest picture. Larger windows show it larger.
const LARGEST: f32 = 1920. * 1080.;
/// Parts of that for computers that cannot draw it in time.
const PARTS: [f32; 4] = [1., 0.5, 0.25, 0.125];
/// With slower pictures than this, it does not look like it moves.
const SLOW: Duration = Duration::from_millis(25);
/// How many slow pictures it takes until they get smaller.
const PATIENCE: u32 = 30;
/// Sound with less than this is silence.
const SILENCE: f32 = 0.01;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Blends into the next preset.
    Next,
    /// Goes to the next preset at once.
    Cut,
    Previous,
}

/// What the window wants to show now.
#[derive(Clone, Debug)]
pub struct Wish {
    /// How large the window is, in pixels.
    pub size: (f32, f32),
    pub step: Option<Step>,
    /// How long each preset stays. Without this, it stays forever.
    pub stay: Option<Duration>,
    /// The names of presets that do not come again.
    pub hidden: BTreeSet<String>,
    pub sound: Vec<Frame>,
    pub now: Instant,
}

/// A picture with its rows from the top to the bottom, and its pixels as the window wants them.
pub struct Picture {
    pub width: u32,
    pub height: u32,
    pub pixels: Vec<u8>,
    /// The name of its preset.
    pub name: &'static str,
}

/// Draws one picture after the other.
pub type Artist = Box<dyn FnMut(&Wish) -> anyhow::Result<Picture> + Send>;

pub type Start = dyn Fn() -> anyhow::Result<Artist> + Send + Sync;

/// Gets MilkDrop ready, which takes a moment.
pub fn start() -> anyhow::Result<Artist> {
    let mut show = Show::new()?;
    Ok(Box::new(move |wish| show.draw(wish)))
}

/// Ends every show together with the program, which does not wait for other threads by itself.
pub fn end() {
    milkdrop::end();
    if let Some(files) = lock(&FILES).upgrade() {
        // Nobody can do anything about it now.
        let _deleted = std::fs::remove_dir_all(files.path());
    }
}

struct Show {
    milkdrop: Milkdrop,
    /// Presets take their images from here.
    _textures: Arc<TempDir>,
    /// All presets, in another order each time.
    presets: Vec<&'static File<'static>>,
    current: Option<usize>,
    /// When the current preset came.
    since: Option<Instant>,
    size: (u16, u16),
    pace: Pace,
    /// Counts the pictures without sound.
    quiet: u16,
}

/// The names of all presets.
pub fn names() -> impl Iterator<Item = &'static str> {
    PRESETS.files().map(name)
}

/// How many presets are left without the hidden ones.
#[must_use]
pub fn count(hidden: &BTreeSet<String>) -> usize {
    names().filter(|name| !hidden.contains(*name)).count()
}

/// The name of a preset is that of its file, which also tells who made it.
fn name(preset: &'static File) -> &'static str {
    let name = preset.path().file_stem().and_then(OsStr::to_str);
    name.unwrap_or_default()
}

impl Show {
    fn new() -> anyhow::Result<Self> {
        let textures = Arc::new(tempfile::tempdir()?);
        *lock(&FILES) = Arc::downgrade(&textures);
        TEXTURES.extract(textures.path())?;
        let mut presets: Vec<_> = PRESETS.files().collect();
        let order = RandomState::new();
        presets.sort_by_cached_key(|preset| order.hash_one(preset.path()));
        Ok(Self {
            milkdrop: Milkdrop::new(textures.path())?,
            _textures: textures,
            presets,
            current: None,
            since: None,
            size: (0, 0),
            pace: Pace::default(),
            quiet: 0,
        })
    }

    /// Draws the next picture.
    fn draw(&mut self, wish: &Wish) -> anyhow::Result<Picture> {
        let is_over = |since: Instant| wish.stay.is_some_and(|stay| wish.now - since >= stay);
        let step = match self.since {
            None => Some(Step::Cut),
            Some(since) => wish.step.or(is_over(since).then_some(Step::Next)),
        };
        if let Some(step) = step {
            self.go(step, wish)?;
        }
        let size = self.pace.size(wish.size);
        if size != self.size {
            self.milkdrop.resize(size.0, size.1)?;
            self.size = size;
        }
        if wish.sound.iter().flatten().all(|ear| ear.abs() < SILENCE) {
            // Many presets are black without sound.
            self.quiet = self.quiet.wrapping_add(1);
            self.milkdrop.hear(&gentle(self.quiet.into()));
        } else {
            self.milkdrop.hear(&wish.sound);
        }
        let start = Instant::now();
        let pixels = self.milkdrop.draw()?;
        self.pace.took(start.elapsed());
        Ok(Picture {
            width: size.0.into(),
            height: size.1.into(),
            pixels,
            name: self
                .current
                .map_or("", |current| name(self.presets[current])),
        })
    }

    /// Goes to the next preset that works here and is not hidden, unless all are.
    fn go(&mut self, step: Step, wish: &Wish) -> anyhow::Result<()> {
        self.since = Some(wish.now);
        self.pace.start_over();
        let count = self.presets.len();
        for distance in 1..=count {
            let index = match (step, self.current) {
                (Step::Previous, Some(current)) => (current + count - distance) % count,
                (_, Some(current)) => (current + distance) % count,
                (_, None) => distance - 1,
            };
            let preset = self.presets[index];
            if !wish.hidden.contains(name(preset))
                && self.milkdrop.show(preset.contents(), step != Step::Cut)?
            {
                self.current = Some(index);
                break;
            }
        }
        Ok(())
    }
}

/// Draws smaller pictures while the computer is too slow for large ones.
#[derive(Default)]
struct Pace {
    /// Which one of [`PARTS`] is drawn.
    part: usize,
    slow: u32,
}

impl Pace {
    /// How large the picture for a window is.
    fn size(&self, (width, height): (f32, f32)) -> (u16, u16) {
        let most = LARGEST * PARTS[self.part];
        let scale = (most / (width * height)).sqrt().min(1.);
        let side = |length: f32| (length * scale).round().max(1.) as u16;
        (side(width), side(height))
    }

    /// Learns how long a picture took. Once can be the fault of another program.
    fn took(&mut self, time: Duration) {
        self.slow = if time > SLOW {
            self.slow + 1
        } else {
            self.slow.saturating_sub(1)
        };
        if self.slow == PATIENCE {
            self.slow = 0;
            self.part = (self.part + 1).min(PARTS.len() - 1);
        }
    }

    /// Another preset can be easier to draw.
    fn start_over(&mut self) {
        self.slow = 0;
        self.part = self.part.saturating_sub(1);
    }
}

/// A slow and quiet wave.
fn gentle(time: f32) -> Vec<Frame> {
    let level = 0.35 + 0.25 * (time * 0.045).sin() + 0.15 * (time * 0.13).sin();
    let sample = |index: u16| {
        let index = f32::from(index);
        let slow = 0.6 * (index * 0.02 + time * 0.07).sin();
        let middle = 0.3 * (index * 0.11 + time * 0.16).sin();
        let fast = 0.1 * (index * 0.5 + time).sin();
        [level * (slow + middle + fast); 2]
    };
    (0..1024).map(sample).collect()
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    /// Draws one color, and remembers what the window wanted.
    #[derive(Default)]
    pub struct Easel {
        pub wishes: Mutex<Vec<Wish>>,
        /// Why it does not start or, later, not draw.
        pub trouble: Mutex<Option<&'static str>>,
    }

    impl Easel {
        pub fn start(self: Arc<Self>) -> Arc<Start> {
            Arc::new(move || {
                self.check()?;
                let easel = Arc::clone(&self);
                Ok(Box::new(move |wish| easel.draw(wish)))
            })
        }

        fn check(&self) -> anyhow::Result<()> {
            let trouble = *self.trouble.lock().unwrap();
            trouble.map_or(Ok(()), |trouble| Err(anyhow::anyhow!(trouble)))
        }

        fn draw(&self, wish: &Wish) -> anyhow::Result<Picture> {
            self.check()?;
            let mut wishes = self.wishes.lock().unwrap();
            wishes.push(wish.clone());
            Ok(Picture {
                width: 2,
                height: 1,
                pixels: vec![wishes.len() as u8; 8],
                name: "Ana - Blue",
            })
        }
    }

    fn wish(now: Instant) -> Wish {
        Wish {
            size: (40., 30.),
            step: None,
            stay: Some(Duration::from_secs(10)),
            hidden: BTreeSet::new(),
            sound: Vec::new(),
            now,
        }
    }

    const fn color(name: &'static str, text: &'static str) -> File<'static> {
        File::new(name, text.as_bytes())
    }

    /// Presets with one color. The second one is broken.
    static COLORS: [File; 4] = [
        color(
            "white.milk",
            "[preset00]\nMILKDROP_PRESET_VERSION=201\nPSVERSION_WARP=2\nPSVERSION_COMP=2\n\
             comp_1=`shader_body\ncomp_2=`{\ncomp_3=`ret = 1;\ncomp_4=`}\n",
        ),
        color("broken.milk", ""),
        color(
            "black.milk",
            "[preset00]\nMILKDROP_PRESET_VERSION=201\nPSVERSION_WARP=2\nPSVERSION_COMP=2\n\
             comp_1=`shader_body\ncomp_2=`{\ncomp_3=`ret = 0;\ncomp_4=`}\n",
        ),
        color(
            "red.milk",
            "[preset00]\nMILKDROP_PRESET_VERSION=201\nPSVERSION_WARP=2\nPSVERSION_COMP=2\n\
             comp_1=`shader_body\ncomp_2=`{\ncomp_3=`ret = float3(1, 0, 0);\ncomp_4=`}\n",
        ),
    ];

    fn colors() -> Show {
        let mut show = Show::new().unwrap();
        show.presets = COLORS.iter().collect();
        show
    }

    #[test]
    fn it_has_the_presets_of_crosstune() {
        assert_eq!(TEXTURES.files().count(), 11);
        let some = names().take(7);
        let hidden = some.chain(["another one"]).map(String::from).collect();
        assert_eq!((count(&BTreeSet::new()), count(&hidden)), (150, 143));
        let mut show = start().unwrap();
        let picture = show(&wish(Instant::now())).unwrap();
        assert_eq!((picture.width, picture.height), (40, 30));
        assert_eq!(picture.pixels.len(), 40 * 30 * 4);
        let has_name = |preset| name(preset) == picture.name;
        assert!(PRESETS.files().any(has_name), "{}", picture.name);

        let show = Show::new().unwrap();
        let textures = show._textures.path().read_dir().unwrap();
        assert_eq!(textures.count(), 11);
        // Another order each time.
        let names = |show: &Show| show.presets.iter().map(|file| name(file)).collect();
        let (one, other): (Vec<_>, Vec<_>) = (names(&show), names(&Show::new().unwrap()));
        assert_ne!(one, other);
        assert_eq!(
            one.into_iter().collect::<BTreeSet<_>>(),
            other.into_iter().collect()
        );
    }

    #[test]
    fn each_preset_stays_for_some_time() {
        let (mut show, start) = (colors(), Instant::now());
        let mut at = |seconds, stay: Option<u64>| {
            let wish = Wish {
                stay: stay.map(Duration::from_secs),
                ..wish(start + Duration::from_secs(seconds))
            };
            show.draw(&wish).unwrap().name
        };
        assert_eq!((at(0, Some(10)), at(9, Some(10))), ("white", "white"));
        // The broken one never comes.
        assert_eq!((at(10, Some(10)), at(19, Some(10))), ("black", "black"));
        assert_eq!((at(20, Some(10)), at(900, None)), ("red", "red"));
        assert_eq!(at(901, Some(10)), "white");
    }

    #[test]
    fn someone_chooses_the_preset() {
        let (mut show, now) = (colors(), Instant::now());
        let mut step = |step, hidden: &[&str]| {
            let wish = Wish {
                step,
                hidden: hidden.iter().copied().map(String::from).collect(),
                ..wish(now)
            };
            let picture = show.draw(&wish).unwrap();
            // A change can start in any part of the picture.
            let greens = picture.pixels.iter().skip(1).step_by(4);
            let greens: Vec<_> = greens.map(|green| usize::from(*green)).collect();
            (picture.name, greens.iter().sum::<usize>() / greens.len())
        };
        // Also at the start.
        assert_eq!(step(Some(Step::Previous), &["white"]), ("black", 0));
        assert_eq!(step(None, &["black"]), ("black", 0));
        // These blend for a while.
        let (name, green) = step(Some(Step::Previous), &[]);
        assert!(name == "white" && green < 255, "{name} {green}");
        assert_eq!(step(Some(Step::Previous), &[]).0, "red");
        assert_eq!(step(Some(Step::Cut), &[]), ("white", 255));
        let (name, green) = step(Some(Step::Next), &["black"]);
        assert!(name == "red" && green > 0, "{name} {green}");
        assert_eq!(step(Some(Step::Cut), &["black"]), ("white", 255));
        // There is no other one.
        let all = ["white", "black", "red"];
        assert_eq!(step(Some(Step::Cut), &all), ("white", 255));
    }

    #[test]
    fn without_presets_there_is_no_name() {
        let mut show = colors();
        let wish = Wish {
            hidden: ["white", "black", "red"].map(String::from).into(),
            ..wish(Instant::now())
        };
        assert_eq!(show.draw(&wish).unwrap().name, "");
    }

    /// Shows the sound as lines.
    static LINES: File = color(
        "lines.milk",
        "[preset00]\nMILKDROP_PRESET_VERSION=201\nPSVERSION_WARP=2\nPSVERSION_COMP=2\n\
         nWaveMode=7\nfWaveScale=1\nwave_r=1\nwave_g=1\nwave_b=1\nwave_x=0.5\nwave_y=0.5\n\
         per_frame_1=wave_a = 1;\n\
         warp_1=`shader_body\nwarp_2=`{\nwarp_3=`ret = 0;\nwarp_4=`}\n\
         comp_1=`shader_body\ncomp_2=`{\ncomp_3=`ret = tex2D(sampler_main, uv).xyz;\ncomp_4=`}\n",
    );

    #[test]
    fn presets_get_the_sound() {
        let draw = |sound: &[Frame]| {
            let mut show = colors();
            show.presets = vec![&LINES];
            // The first picture with silence is hardly gentle, and the others are.
            let wish = Wish {
                sound: sound.to_vec(),
                ..wish(Instant::now())
            };
            let pictures = [(); 9].map(|()| show.draw(&wish).unwrap().pixels);
            (pictures[1] == pictures[8], pictures[8].clone())
        };
        let high = [[0.8, 0.8]; 1024];
        let low = [[-0.8, -0.8]; 1024];
        let ((high_stays, high), (low_stays, low)) = (draw(&high), draw(&low));
        assert!(high_stays && low_stays && high != low);
        let (silence_stays, silence) = draw(&[]);
        assert!(!silence_stays && silence != high && silence != low);
    }

    #[test]
    fn silence_gets_a_gentle_wave() {
        let mut show = colors();
        let mut quiet = |sound: &[Frame]| {
            let wish = Wish {
                sound: sound.to_vec(),
                ..wish(Instant::now())
            };
            show.draw(&wish).unwrap();
            show.quiet
        };
        assert_eq!(quiet(&[]), 1);
        assert_eq!(quiet(&[[0.009, -0.009]]), 2);
        assert_eq!(quiet(&[[0., 0.], [0., -0.01]]), 2);
        assert_eq!(quiet(&[[0.01, 0.]]), 2);

        let near = |time: f32, index: usize, expected: f32| {
            let wave = gentle(time);
            assert_eq!(wave.len(), 1024);
            let [left, right] = wave[index];
            assert!(left == right, "{left} {right}");
            assert!((left - expected).abs() < 1e-4, "{time} {index}: {left}");
        };
        near(0., 0, 0.);
        near(0., 100, 0.07677);
        near(20., 100, 0.13926);
        near(50., 1000, -0.52798);
    }

    #[test]
    fn slow_computers_get_smaller_pictures() {
        let mut pace = Pace::default();
        let full = (1920., 1080.);
        assert_eq!(pace.size(full), (1920, 1080));
        assert_eq!(pace.size((3840., 2160.)), (1920, 1080));
        assert_eq!(pace.size((800.4, 600.6)), (800, 601));
        assert_eq!(pace.size((0., 0.)), (1, 1));
        let slow = SLOW + Duration::from_nanos(1);
        for _ in 1..PATIENCE {
            pace.took(slow);
        }
        // One of them was in time.
        pace.took(SLOW);
        pace.took(slow);
        assert_eq!(pace.size(full), (1920, 1080));
        pace.took(slow);
        assert_eq!(pace.size(full), (1358, 764));
        for sizes in [(960, 540), (679, 382), (679, 382)] {
            for _ in 0..PATIENCE {
                pace.took(slow);
            }
            assert_eq!(pace.size(full), sizes);
        }
        // The next preset can be faster.
        pace.took(slow);
        pace.start_over();
        assert_eq!((pace.size(full), pace.slow), ((960, 540), 0));
        pace.start_over();
        pace.start_over();
        pace.start_over();
        assert_eq!(pace.size(full), (1920, 1080));
    }

    #[test]
    fn every_preset_draws() {
        let mut show = Show::new().unwrap();
        let now = Instant::now();
        let first = show.draw(&wish(now)).unwrap().name;
        let mut names = BTreeSet::from([first]);
        for _ in 1..PRESETS.files().count() {
            let wish = Wish {
                step: Some(Step::Cut),
                ..wish(now)
            };
            names.insert(show.draw(&wish).unwrap().name);
        }
        assert_eq!(names.len(), PRESETS.files().count());
    }
}
