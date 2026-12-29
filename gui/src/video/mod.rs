//! Shows the video of a song in time with it.

pub mod mp4;
mod paint;

use std::collections::VecDeque;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use re_rav1d::dav1d::{Decoder, Picture as Frame, Settings};

use self::mp4::{Index, Part, Sample};
use crate::visual::show::Picture;

/// Reads this many bytes from a place in the file, or less at its end.
pub type Source = dyn Fn(u64, u64) -> Result<Vec<u8>, String> + Send + Sync;

/// How much of the start of the file is read at once. A list for ten hours has place there.
const HEAD: u64 = 128 * 1024;
/// More pixels than any video that the command asks for.
const LARGEST: u32 = 1920 * 1088;
const THREADS: u32 = 4;
/// How long a picture waits for the sound, in seconds. After a pause or a jump, that begins a bit
/// before what was shown.
const PATIENCE: f64 = 0.3;
/// How many parts come at the same time. One that comes too late is not of use, but starting others
/// meanwhile makes all of them slower.
const ORDERS: usize = 2;
/// How long the network or the computer can keep someone waiting for pictures.
const LATEST: Duration = Duration::from_secs(20);
/// The most that counts of this between two looks. After more, nobody wanted pictures meanwhile.
const LOOK: Duration = Duration::from_millis(50);
/// A picture that takes longer to decode is for a moment that is over. After a jump, there can be
/// one, because it needs all pictures of its part before it.
const LONG: Duration = Duration::from_millis(250);
const STRANGE: &str = "This video has a format that the player does not know";
const SLOW: &str = "The network is too slow for this video";
const BUSY: &str = "This computer is too slow for this video";

/// A part that is on its way.
struct Order {
    number: usize,
    bytes: JoinHandle<Result<Vec<u8>, String>>,
    /// Nobody needed it yet when this began.
    is_early: bool,
}

/// Decodes a video, picture by picture.
pub struct Projector {
    source: Arc<Source>,
    index: Index,
    decoder: Decoder,
    /// The part that is decoded now.
    part: Option<usize>,
    bytes: Vec<u8>,
    /// What is left of it.
    samples: VecDeque<Sample>,
    /// The part after it, the one that is needed now, or those that were needed before.
    orders: Vec<Order>,
    /// Whether the last look came before the part that it needed.
    is_late: bool,
    /// A picture that comes later.
    next: Option<(u64, Frame)>,
    /// The time of the last picture that was shown.
    shown: Option<u64>,
    /// How many parts in a row had no picture that anyone could decode.
    broken: u8,
}

impl Projector {
    /// Reads what the file has.
    pub fn new(source: Arc<Source>) -> Result<Self, String> {
        let index = Index::read(&source(0, HEAD)?).ok_or(STRANGE)?;
        let mut settings = Settings::new();
        settings.set_n_threads(THREADS);
        // Each picture comes out as soon as its data is in.
        settings.set_max_frame_delay(1);
        settings.set_frame_size_limit(LARGEST);
        Ok(Self {
            source,
            index,
            decoder: Decoder::with_settings(&settings).map_err(|error| error.to_string())?,
            part: None,
            bytes: Vec::new(),
            samples: VecDeque::new(),
            orders: Vec::new(),
            is_late: false,
            next: None,
            shown: None,
            // Nobody waits for the second part of a file without any pictures.
            broken: 1,
        })
    }

    /// The time in the file, and the part that has it.
    fn place(&self, seconds: f64) -> (u64, usize) {
        let time = (seconds * f64::from(self.index.scale)) as u64;
        (time, self.index.at(time))
    }

    /// Lets the part for this time in seconds come before someone needs it.
    pub fn prepare(&mut self, seconds: f64) {
        self.order(self.place(seconds).1, true);
    }

    /// The picture for this time in seconds, unless it is still the last one or not here yet. This
    /// never waits for the network.
    pub fn show(&mut self, seconds: f64) -> Result<Option<Picture>, String> {
        let (time, part) = self.place(seconds);
        let early = self.shown.map_or(0, |shown| shown.saturating_sub(time));
        let waits = early > 0 && early as f64 <= PATIENCE * f64::from(self.index.scale);
        let is_new = !waits && (self.part != Some(part) || early > 0);
        self.is_late = is_new && !self.load(part)?;
        if waits || self.is_late {
            return Ok(None);
        }
        // The one after it can come already.
        self.order(part + 1, true);
        let mut due = None;
        while let Some(next) = self.next.take().or_else(|| self.decode()) {
            if next.0 > time {
                self.next = Some(next);
                break;
            }
            due = Some(next);
        }
        if self.broken > 1 {
            return Err(STRANGE.into());
        }
        let Some((time, frame)) = due else {
            return Ok(None);
        };
        self.shown = Some(time);
        paint::paint(&frame).map(Some).ok_or_else(|| STRANGE.into())
    }

    /// Shows a picture the next time, also the same one. Nobody sees the last one anymore.
    pub const fn forget(&mut self) {
        // This is far from every other time.
        self.shown = Some(u64::MAX);
    }

    /// Goes to a part, or to the start of the one that is there. Returns whether it is there.
    fn load(&mut self, number: usize) -> Result<bool, String> {
        if self.part != Some(number) {
            let Some(bytes) = self.fetch(number)? else {
                return Ok(false);
            };
            (self.part, self.bytes) = (Some(number), bytes);
        }
        self.decoder.flush();
        (self.next, self.shown) = (None, None);
        self.samples = mp4::samples(&self.bytes).ok_or(STRANGE)?.into();
        self.broken += 1;
        Ok(true)
    }

    /// The bytes of a part once they are here.
    fn fetch(&mut self, number: usize) -> Result<Option<Vec<u8>>, String> {
        let mut orders = self.orders.iter();
        let place = orders.position(|order| order.number == number && order.bytes.is_finished());
        let Some(place) = place else {
            self.order(number, false);
            return Ok(None);
        };
        let Order {
            bytes, is_early, ..
        } = self.orders.swap_remove(place);
        let bytes = bytes.join().unwrap_or_else(|_| Err(STRANGE.into()));
        if bytes.is_err() && is_early {
            // It gets another chance now that someone needs it.
            self.order(number, false);
            return Ok(None);
        }
        bytes.map(Some)
    }

    /// Lets a part come, if there is one with this number and not too many others come now.
    fn order(&mut self, number: usize, is_early: bool) {
        // Nobody needs what came too late.
        self.orders
            .retain(|order| order.number == number || !order.bytes.is_finished());
        let is_there = self.orders.iter().any(|order| order.number == number);
        if is_there || self.orders.len() == ORDERS {
            return;
        }
        let Some(Part { start, size, .. }) = self.index.part(number) else {
            return;
        };
        let source = Arc::clone(&self.source);
        self.orders.push(Order {
            number,
            bytes: std::thread::spawn(move || source(start, size)),
            is_early,
        });
    }

    /// The next picture of this part. What nobody can decode is left out.
    fn decode(&mut self) -> Option<(u64, Frame)> {
        loop {
            if let Ok(frame) = self.decoder.get_picture() {
                let time = frame.timestamp().unwrap_or_default();
                self.broken = 0;
                return Some((time.cast_unsigned(), frame));
            }
            let sample = self.samples.pop_front()?;
            let data = self.bytes.get(sample.place)?.to_vec();
            let time = sample.time.cast_signed();
            if self
                .decoder
                .send_data(data, None, Some(time), None)
                .is_err()
            {
                // It takes nothing else before that. The pictures go on with the next part.
                self.decoder.flush();
            }
        }
    }
}

/// The video of a song.
pub struct Video {
    projector: Projector,
    /// Which moment of the song has which moment of the video, in milliseconds.
    parts: Vec<(u64, u64)>,
    /// How long someone waits for the network already.
    late: Duration,
    /// How much longer the computer has decoded late pictures than it had nothing to do.
    busy: Duration,
    /// The end of the last look for a picture.
    looked: Option<Instant>,
    /// The picture for the start of the song, until someone hears that.
    first: Option<Picture>,
}

impl Video {
    pub fn new(projector: Projector, parts: Vec<(u64, u64)>) -> Self {
        Self {
            projector,
            parts,
            late: Duration::ZERO,
            busy: Duration::ZERO,
            looked: None,
            first: None,
        }
    }

    /// See [`Projector::forget`].
    pub const fn forget(&mut self) {
        // The first one comes anyway.
        if self.first.is_none() {
            self.projector.forget();
        }
    }

    /// Lets the first pictures come before the song plays.
    pub fn prepare(&mut self) {
        self.projector.prepare(moment(&self.parts, 0.));
    }

    /// The picture for this moment of the song. See [`Projector::show`]. Before zero, the first one
    /// gets ready and does not come yet. Fails when none came for a long time, or most of them came
    /// too late.
    pub fn show(
        &mut self,
        seconds: f64,
        clock: impl Fn() -> Instant,
    ) -> Result<Option<Picture>, String> {
        let start = clock();
        let moment = moment(&self.parts, seconds.max(0.));
        let picture = self.projector.show(moment)?;
        if picture.is_some() {
            self.first = picture;
        } else if self.projector.is_late && self.first.take().is_some() {
            // Someone went to another time, and can come back.
            self.projector.forget();
        }
        let end = clock();
        let (took, pause) = (end - start, start - self.looked.unwrap_or(start));
        self.looked = Some(end);
        self.late = if self.projector.is_late {
            self.late + pause.min(LOOK)
        } else {
            Duration::ZERO
        };
        self.busy = self.busy.saturating_sub(pause);
        if took > LONG {
            self.busy += took;
        }
        if self.late > LATEST {
            return Err(SLOW.into());
        }
        if self.busy > LATEST {
            return Err(BUSY.into());
        }
        Ok(if seconds < 0. {
            None
        } else {
            self.first.take()
        })
    }
}

/// The moment of the video for one of the song. Before the first part, it is that of the first.
fn moment(parts: &[(u64, u64)], seconds: f64) -> f64 {
    let begun = |part: &&(u64, u64)| part.0 as f64 / 1000. <= seconds;
    let part = parts.iter().rev().find(begun).or(parts.first());
    let (song, video) = part.copied().unwrap_or_default();
    (seconds + (video as f64 - song as f64) / 1000.).max(0.)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use crate::sound::lock;
    use fake_youtube::eventually;
    use std::cell::Cell;
    use std::ops::Range;
    use std::sync::Mutex;

    /// Four parts of a second. Each has twelve pictures, and each picture is a little lighter than
    /// the one before.
    pub const STEPS: &[u8] = include_bytes!("../../tests/video/steps.mp4");

    /// The number of a picture, from its light.
    pub fn number(pixels: &[u8]) -> u32 {
        let middle = pixels[(24 * 64 + 32) * 4];
        let light = f32::from(middle) / 255. * 219.;
        (light / 4.).round() as u32
    }

    impl Video {
        /// Whether something of it is on its way.
        pub fn is_reading(&self) -> bool {
            let mut orders = self.projector.orders.iter();
            orders.any(|order| !order.bytes.is_finished())
        }

        /// Whether its first picture waits for the song.
        pub fn is_ready(&self) -> bool {
            self.first.is_some()
        }
    }

    /// A file in a place that can fail.
    struct Shelf {
        data: Mutex<Vec<u8>>,
        reads: Mutex<Vec<(u64, u64)>>,
        /// The places that fail once.
        failures: Mutex<Vec<u64>>,
    }

    impl Shelf {
        fn new(data: &[u8]) -> Arc<Self> {
            Arc::new(Self {
                data: Mutex::new(data.to_vec()),
                reads: Mutex::default(),
                failures: Mutex::default(),
            })
        }

        fn source(self: &Arc<Self>) -> Arc<Source> {
            let shelf = Arc::clone(self);
            Arc::new(move |start, size| {
                lock(&shelf.reads).push((start, size));
                let mut failures = lock(&shelf.failures);
                if let Some(index) = failures.iter().position(|place| *place == start) {
                    failures.remove(index);
                    return Err("No network".into());
                }
                let data = lock(&shelf.data);
                let start = (start as usize).min(data.len());
                let end = (start + size as usize).min(data.len());
                Ok(data[start..end].to_vec())
            })
        }

        fn projector(self: &Arc<Self>) -> Projector {
            Projector::new(self.source()).unwrap()
        }

        /// Waits until the part that comes next is there.
        fn wait_for(&self, count: usize) {
            eventually("the next part", || lock(&self.reads).len() == count);
        }
    }

    fn part(number: usize) -> Part {
        Index::read(STEPS).unwrap().part(number).unwrap()
    }

    /// Where a part of the file begins.
    pub fn place(number: usize) -> u64 {
        part(number).start
    }

    /// Waits until the part for this time is there.
    fn wait(projector: &mut Projector, seconds: f64) -> Result<Option<Picture>, String> {
        let mut picture = Ok(None);
        eventually("a part", || {
            picture = projector.show(seconds);
            picture.is_err() || !projector.is_late
        });
        picture
    }

    /// The number of the picture for this time, or nothing when it is still the last one.
    fn show(projector: &mut Projector, seconds: f64) -> Option<u32> {
        let picture = wait(projector, seconds).unwrap()?;
        Some(number(&picture.pixels))
    }

    #[test]
    fn each_moment_has_its_picture() {
        let shelf = Shelf::new(STEPS);
        let mut projector = shelf.projector();
        for (seconds, expected) in [
            (0., Some(0)),
            (0.08, None),
            (0.084, Some(1)),
            // Those that are too late are left out.
            (0.51, Some(6)),
            (0.51, None),
            (0.99, Some(11)),
            // The next part, and one after some others.
            (1., Some(12)),
            (3.5, Some(42)),
            // Back in the same part, and in another one.
            (3.1, Some(37)),
            (0.25, Some(3)),
            // The last one stays until the end of the song.
            (100., Some(47)),
            (200., None),
        ] {
            assert_eq!(show(&mut projector, seconds), expected, "{seconds}");
        }
    }

    /// After a pause, the sound begins a bit before the time that was shown.
    #[test]
    fn a_picture_waits_for_the_sound() {
        let shelf = Shelf::new(STEPS);
        let mut projector = shelf.projector();
        for (seconds, expected) in [
            (1.1, Some(13)),
            (0.8, None),
            (1.09, None),
            (1.17, Some(14)),
            // This is not a pause anymore.
            (0.8, Some(9)),
        ] {
            assert_eq!(show(&mut projector, seconds), expected, "{seconds}");
            if expected.is_none() {
                // The part that is there does not come again meanwhile.
                assert!(projector.orders.iter().all(|order| order.number == 2));
            }
        }
        // Someone has seen something else since.
        projector.forget();
        assert_eq!(show(&mut projector, 0.8), Some(9));
        assert_eq!(show(&mut projector, 0.8), None);
        projector.forget();
        assert_eq!(show(&mut projector, 0.7), Some(8));
        // Before the first picture, there is nothing to forget, and nothing comes twice.
        let mut projector = Shelf::new(STEPS).projector();
        projector.forget();
        assert_eq!(show(&mut projector, 0.), Some(0));
        assert_eq!(show(&mut projector, 0.), None);
    }

    #[test]
    fn the_next_part_comes_before_it_is_needed() {
        let shelf = Shelf::new(STEPS);
        let mut projector = shelf.projector();
        assert_eq!(*lock(&shelf.reads), [(0, HEAD)]);
        let place = |number| (part(number).start, part(number).size);
        show(&mut projector, 0.);
        shelf.wait_for(3);
        assert_eq!(lock(&shelf.reads)[1..], [place(0), place(1)]);
        // It is there already, and not read again.
        show(&mut projector, 1.5);
        shelf.wait_for(4);
        assert_eq!(lock(&shelf.reads)[3], place(2));
        show(&mut projector, 1.);
        assert_eq!(lock(&shelf.reads).len(), 4);
        // Nothing comes after the last one, and what was ahead is not needed.
        show(&mut projector, 3.);
        assert_eq!(lock(&shelf.reads)[4..], [place(3)]);
    }

    #[test]
    fn a_part_that_does_not_come_is_asked_for_again() {
        let shelf = Shelf::new(STEPS);
        let mut projector = shelf.projector();
        let fail = |numbers: &[usize]| {
            let places = numbers.iter().map(|number| part(*number).start);
            lock(&shelf.failures).extend(places);
        };
        fail(&[1, 3, 3]);
        assert_eq!(show(&mut projector, 0.), Some(0));
        shelf.wait_for(3);
        assert_eq!(show(&mut projector, 1.), Some(12));
        // The part after it still comes ahead.
        shelf.wait_for(5);
        assert_eq!(show(&mut projector, 2.), Some(24));
        shelf.wait_for(6);
        assert_eq!(wait(&mut projector, 3.).err(), Some("No network".into()));
        assert_eq!(show(&mut projector, 3.), Some(36));
        lock(&shelf.failures).push(0);
        let error = Projector::new(shelf.source()).err();
        assert_eq!(error, Some("No network".into()));
    }

    /// The network can hang, and MilkDrop and other videos do not wait for that.
    #[test]
    fn nobody_waits_for_a_part() {
        let shelf = Shelf::new(STEPS);
        let mut projector = shelf.projector();
        for (seconds, expected) in [(0., 0), (2., 24)] {
            let network = lock(&shelf.data);
            for _ in 0..3 {
                assert!(projector.show(seconds).unwrap().is_none());
            }
            // Someone can go somewhere else meanwhile, and come back.
            assert!(projector.show(3.).unwrap().is_none());
            assert!(projector.show(seconds).unwrap().is_none());
            drop(network);
            assert_eq!(show(&mut projector, seconds), Some(expected));
        }
    }

    /// Makes some pictures of a part so that nobody can decode them.
    fn broken(parts: Range<usize>, pictures: Range<usize>) -> Vec<u8> {
        let mut broken = STEPS.to_vec();
        for number in parts {
            let start = part(number).start as usize;
            let bytes = &STEPS[start..start + part(number).size as usize];
            for sample in &mp4::samples(bytes).unwrap()[pictures.clone()] {
                broken[start + sample.place.start..start + sample.place.end].fill(0xff);
            }
        }
        broken
    }

    #[test]
    fn pictures_go_on_after_a_broken_one() {
        let mut projector = Shelf::new(&broken(1..2, 4..6)).projector();
        assert_eq!(show(&mut projector, 1.27), Some(15));
        projector.show(1.99).unwrap();
        assert_eq!(show(&mut projector, 2.), Some(24));
        // The one from before does not count anymore after a part without any.
        let mut projector = Shelf::new(&broken(1..2, 0..12)).projector();
        for (seconds, expected) in [(2.5, Some(30)), (1.2, None), (2.4, Some(28)), (1.2, None)] {
            assert_eq!(show(&mut projector, seconds), expected, "{seconds}");
        }
        // Nobody expects more after a second one like that.
        let mut projector = Shelf::new(&broken(1..3, 0..12)).projector();
        assert_eq!(show(&mut projector, 0.5), Some(6));
        assert_eq!(show(&mut projector, 1.2), None);
        assert_eq!(wait(&mut projector, 2.4).err(), Some(STRANGE.into()));
    }

    #[test]
    fn a_strange_file_says_so() {
        let error = |data: &[u8]| {
            let projector = Projector::new(Shelf::new(data).source());
            let shown = projector.and_then(|mut projector| wait(&mut projector, 0.));
            shown.err()
        };
        assert_eq!(error(STEPS), None);
        assert_eq!(error(b"No video"), Some(STRANGE.into()));
        // Each pixel has its own color. YouTube has no such videos.
        let full = include_bytes!("../../tests/video/full.mp4");
        assert_eq!(error(full), Some(STRANGE.into()));
        // It has more pixels than the command asks for.
        let large = include_bytes!("../../tests/video/large.mp4");
        assert_eq!(error(large), Some(STRANGE.into()));
        // The list of the pictures is fine, and they are not.
        assert_eq!(error(&broken(0..1, 0..12)), Some(STRANGE.into()));
        assert_eq!(error(&broken(0..1, 1..12)), None);
        // The end is missing, and with it the pictures.
        let end = part(0).start + part(0).size - 1;
        assert_eq!(error(&STEPS[..end as usize]), Some(STRANGE.into()));
    }

    /// Its size is odd, so the last pixels have a color for themselves.
    #[test]
    fn a_picture_has_the_colors_of_the_video() {
        let data = include_bytes!("../../tests/video/colors.mp4");
        let mut projector = Shelf::new(data).projector();
        let picture = wait(&mut projector, 0.).unwrap().unwrap();
        assert_eq!((picture.width, picture.height), (35, 19));
        assert_eq!(picture.pixels.len(), 35 * 19 * 4);
        let (pixels, _) = picture.pixels.as_chunks::<4>();
        // The file has a mix of them between both.
        let [red, blue, green, white] = [[0, 0, 255], [255, 0, 0], [0, 255, 0], [255; 3]];
        for (rows, left, right) in [(0..9, red, blue), (12..19, green, white)] {
            for row in rows {
                for (column, expected) in [(0, left), (15, left), (34, right)] {
                    let found = pixels[row * 35 + column];
                    let mut parts = found.iter().zip(expected);
                    let is_right = parts.all(|(found, expected)| found.abs_diff(expected) < 12);
                    assert!(is_right, "{row} {column} {found:?}");
                }
            }
        }
    }

    #[test]
    fn a_video_can_begin_before_or_after_the_song() {
        let same = |found: f64, expected: f64| assert!((found - expected).abs() < 1e-9, "{found}");
        same(moment(&[], 3.), 3.);
        // The song begins after 4 seconds of the video, and a part of the video is left out.
        let parts = [(0, 4000), (10_000, 20_000)];
        same(moment(&parts, 0.), 4.);
        same(moment(&parts, 9.999), 13.999);
        same(moment(&parts, 10.), 20.);
        same(moment(&parts, 12.5), 22.5);
        // The video begins after 3 seconds of the song.
        let parts = [(3000, 0)];
        same(moment(&parts, 1.), 0.);
        same(moment(&parts, 5.), 2.);
        let mut video = Video::new(Shelf::new(STEPS).projector(), vec![(0, 2000)]);
        eventually("a picture", || {
            let picture = video.show(0.5, Instant::now).unwrap();
            picture.is_some_and(|picture| number(&picture.pixels) == 30)
        });
    }

    /// The first part can be another one than that of the file.
    #[test]
    fn the_first_part_comes_before_the_song() {
        let shelf = Shelf::new(STEPS);
        let mut video = Video::new(shelf.projector(), vec![(0, 2000)]);
        video.prepare();
        shelf.wait_for(2);
        assert_eq!(lock(&shelf.reads)[1].0, part(2).start);
        eventually("a picture", || {
            video.show(0., Instant::now).unwrap().is_some()
        });
        shelf.wait_for(3);
        assert_eq!(lock(&shelf.reads)[2].0, part(3).start);
    }

    /// The song before is still heard, and decoding can take longer than that.
    #[test]
    fn the_first_picture_waits_for_the_song() {
        let shelf = Shelf::new(STEPS);
        let mut video = Video::new(shelf.projector(), vec![(0, 1000)]);
        let show = |video: &mut Video, seconds: f64| {
            let picture = video.show(seconds, Instant::now).unwrap();
            picture.map(|picture| number(&picture.pixels))
        };
        let wait = |video: &mut Video| {
            eventually("the first picture", || {
                assert_eq!(show(video, -0.2), None);
                video.is_ready()
            });
        };
        wait(&mut video);
        assert_eq!(show(&mut video, -0.01), None);
        // It is not decoded again.
        video.forget();
        assert!(video.projector.shown < Some(u64::MAX));
        assert_eq!(show(&mut video, 0.), Some(12));
        assert_eq!(show(&mut video, 0.01), None);
        assert_eq!(show(&mut video, 0.1), Some(13));
        // Someone goes to another time before the song begins, also to one that is not here yet.
        video.forget();
        wait(&mut video);
        assert_eq!(show(&mut video, 0.2), Some(14));
        video.forget();
        wait(&mut video);
        // They can come back before that is here.
        assert_eq!(show(&mut video, 2.2), None);
        assert_eq!(show(&mut video, 0.), Some(12));
        video.forget();
        wait(&mut video);
        let mut other = None;
        eventually("the other part", || {
            other = show(&mut video, 2.2);
            other.is_some()
        });
        assert_eq!(other, Some(38));
        // Nobody needs what is before the start.
        assert!(
            lock(&shelf.reads)
                .iter()
                .all(|read| read.0 != part(0).start)
        );
    }

    /// Each part comes after the time for which it is needed.
    #[test]
    fn a_slow_network_shows_what_it_can() {
        let shelf = Shelf::new(STEPS);
        let mut projector = shelf.projector();
        let network = lock(&shelf.data);
        for seconds in [0., 1., 2.] {
            assert!(projector.show(seconds).unwrap().is_none());
        }
        // Two come at once, and nobody asks for them again.
        shelf.wait_for(3);
        for _ in 0..3 {
            assert!(projector.show(1.5).unwrap().is_none());
        }
        assert_eq!(projector.orders.len(), 2);
        drop(network);
        assert_eq!(show(&mut projector, 1.5), Some(18));
        shelf.wait_for(4);
        let mut places: Vec<_> = lock(&shelf.reads)[1..].iter().map(|read| read.0).collect();
        places.sort_unstable();
        assert_eq!(places, [0, 1, 2].map(|number| part(number).start));
    }

    /// It can also take so long that no picture comes at all.
    #[test]
    fn a_network_that_is_too_slow_says_so() {
        let shelf = Shelf::new(STEPS);
        let [mut video, mut other] = [(), ()].map(|()| Video::new(shelf.projector(), Vec::new()));
        let mut now = Instant::now();
        let slow = lock(&shelf.data);
        let mut wait = |video: &mut Video, seconds: f64, step: u64, count: usize| {
            let looks = (0..count).map(|_| {
                now += Duration::from_millis(step);
                video.show(seconds, || now)
            });
            looks.last().unwrap().err()
        };
        // The first look has nothing before it.
        assert_eq!(wait(&mut video, 0., 10, 1 + 2000), None);
        assert_eq!(wait(&mut video, 0., 10, 1), Some(SLOW.into()));
        // Nobody saw the player for most of this time.
        assert_eq!(wait(&mut other, 0., 60_000, 1 + 400), None);
        drop(slow);
        eventually("a picture", || {
            wait(&mut other, 0., 0, 1).is_none() && other.late.is_zero()
        });
        // From here, it begins again.
        let slow = lock(&shelf.data);
        assert_eq!(wait(&mut other, 3., 50, 400), None);
        assert_eq!(wait(&mut other, 3., 50, 1), Some(SLOW.into()));
        drop(slow);
    }

    /// Someone would only see a picture every few seconds.
    #[test]
    fn a_computer_that_is_too_slow_says_so() {
        let shelf = Shelf::new(STEPS);
        let new = |()| Video::new(shelf.projector(), Vec::new());
        let [mut video, mut other, mut rested] = [(), (), ()].map(new);
        let now = Cell::new(Instant::now());
        for video in [&mut video, &mut other, &mut rested] {
            // The start is there, and no time has passed.
            eventually("a picture", || {
                video.show(0., || now.get()).unwrap().is_some()
            });
        }
        // Each look needs so long, and so long passes until the next one.
        let look = |video: &mut Video, took: u64, pause: u64, count: usize| {
            let looks = (0..count).map(|_| {
                let is_start = Cell::new(true);
                let shown = video.show(0., || {
                    let time = if is_start.replace(false) { 0 } else { took };
                    now.set(now.get() + Duration::from_millis(time));
                    now.get()
                });
                now.set(now.get() + Duration::from_millis(pause));
                shown
            });
            looks.last().unwrap().err()
        };
        // This is slow, and the pictures are still in time.
        assert_eq!(look(&mut video, 250, 10, 200), None);
        // Many jumps are no reason either, when it has nothing to do between them.
        for _ in 0..20 {
            assert_eq!(look(&mut video, 2000, 10, 1), None);
            assert_eq!(look(&mut video, 5, 40, 60), None);
        }
        assert_eq!(look(&mut video, 1000, 0, 20), None);
        assert_eq!(look(&mut video, 1000, 10, 1), Some(BUSY.into()));
        // It has nothing to do before these.
        assert_eq!(look(&mut rested, 1000, 2000, 60), None);
        // One that is in time does not make up for those before it.
        for _ in 0..20 {
            assert_eq!(look(&mut other, 1000, 10, 1), None);
            assert_eq!(look(&mut other, 5, 10, 1), None);
        }
        assert_eq!(look(&mut other, 1000, 10, 1), Some(BUSY.into()));
    }
}
