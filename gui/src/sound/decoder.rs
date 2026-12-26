//! Turns the bytes of a song into sound.

use symphonia::core::codecs::audio::{AudioDecoder, AudioDecoderOptions};
use symphonia::core::errors::{Error, SeekErrorKind};
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, FormatReader, SeekMode, SeekTo, TrackType};
use symphonia::core::io::{MediaSource, MediaSourceStream};
use symphonia::core::meta::MetadataOptions;
use symphonia::core::units::{Time, TimeBase};

use super::Frame;

/// Sound that belongs together, and where in the song it starts.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Block {
    pub seconds: f64,
    pub frames: Vec<Frame>,
    /// Frames per second.
    pub rate: u32,
    pub channels: usize,
    /// The size it had in the file.
    pub bytes: usize,
}

pub struct Decoder {
    file: Box<dyn FormatReader>,
    decoder: Box<dyn AudioDecoder>,
    track: u32,
    time_base: TimeBase,
    samples: Vec<f32>,
}

/// Less than the length of a block, in seconds.
const A_MOMENT: f64 = 0.01;
const UNKNOWN: &str = "This song has a format that YTMusicFS cannot play";

impl Decoder {
    pub fn new(file: Box<dyn MediaSource>) -> Result<Self, String> {
        let stream = MediaSourceStream::new(file, Default::default());
        let (hint, format, metadata) = (
            Hint::new(),
            FormatOptions::default(),
            MetadataOptions::default(),
        );
        let probe = symphonia::default::get_probe().probe(&hint, stream, format, metadata);
        let file = probe.map_err(|error| explain(&error))?;
        let track = file.default_track(TrackType::Audio).ok_or(UNKNOWN)?;
        let codec = track.codec_params.as_ref().and_then(|codec| codec.audio());
        let (codec, options) = (codec.ok_or(UNKNOWN)?, AudioDecoderOptions::default());
        let decoder = symphonia::default::get_codecs().make_audio_decoder(codec, &options);
        Ok(Self {
            decoder: decoder.map_err(|error| explain(&error))?,
            track: track.id,
            time_base: track.time_base.ok_or(UNKNOWN)?,
            file,
            samples: Vec::new(),
        })
    }

    /// Goes to the block before a time, in a song that was just opened: a block only sounds right
    /// after that one. Returns false when the song ends before it.
    pub fn start_at(&mut self, seconds: f64) -> Result<bool, String> {
        Ok(seconds == 0. || self.seek((seconds - A_MOMENT).max(0.))?)
    }

    /// Goes to a time in the song. Returns false when the song ends before it.
    pub fn seek(&mut self, seconds: f64) -> Result<bool, String> {
        let to = SeekTo::Time {
            time: Time::try_from_secs_f64(seconds).unwrap_or_default(),
            track_id: Some(self.track),
        };
        let found = self.file.seek(SeekMode::Accurate, to);
        self.decoder.reset();
        if let Err(Error::SeekError(SeekErrorKind::OutOfRange)) = found {
            return Ok(false);
        }
        found.map(|_| true).map_err(|error| explain(&error))
    }

    /// The next block, or `None` at the end of the song.
    pub fn decode(&mut self) -> Result<Option<Block>, String> {
        loop {
            let packet = self.file.next_packet().map_err(|error| explain(&error))?;
            let Some(packet) = packet else {
                return Ok(None);
            };
            // A broken part does not stop the song.
            let Ok(sound) = self.decoder.decode(&packet) else {
                continue;
            };
            let time = self.time_base.calc_time_saturating(packet.pts);
            let (seconds, rate) = (time.as_secs_f64(), sound.spec().rate());
            let channels = sound.num_planes();
            sound.copy_to_vec_interleaved(&mut self.samples);
            let frames = self.samples.chunks_exact(channels).map(stereo);
            return Ok(Some(Block {
                seconds,
                frames: frames.collect(),
                rate,
                channels,
                bytes: packet.data.len(),
            }));
        }
    }
}

/// The first two channels, or the only one for both ears.
fn stereo(samples: &[f32]) -> Frame {
    match samples {
        [left, right, ..] => [*left, *right],
        [both] => [*both; 2],
        [] => Frame::default(),
    }
}

fn explain(error: &Error) -> String {
    match error {
        // What went wrong while reading, in the words of `ytmusicfs`.
        Error::IoError(error) if error.kind() == std::io::ErrorKind::Other => error.to_string(),
        _ => UNKNOWN.to_owned(),
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use std::io::{Cursor, ErrorKind, Read, Seek, SeekFrom};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    /// Three seconds of 440 Hz on the left and 880 Hz on the right, in pieces of one second like
    /// the songs of YouTube.
    pub const TONE: &[u8] = include_bytes!("../../tests/tone.m4a");
    /// One second of 440 Hz with one channel and 48000 frames per second.
    pub const MONO: &[u8] = include_bytes!("../../tests/mono.m4a");

    fn decode(decoder: &mut Decoder) -> Vec<Block> {
        std::iter::from_fn(|| decoder.decode().unwrap()).collect()
    }

    fn open(bytes: &'static [u8]) -> Decoder {
        Decoder::new(Box::new(Cursor::new(bytes))).unwrap()
    }

    /// How often the sound of one ear goes up through zero in a second.
    fn pitch(frames: &[Frame], ear: usize, rate: u32) -> f64 {
        let ups = frames
            .windows(2)
            .filter(|pair| pair[0][ear] < 0. && pair[1][ear] >= 0.);
        ups.count() as f64 * f64::from(rate) / frames.len() as f64
    }

    #[test]
    fn a_song_becomes_sound() {
        let blocks = decode(&mut open(TONE));
        let frames: Vec<_> = blocks
            .iter()
            .flat_map(|block| block.frames.clone())
            .collect();
        assert!(
            (frames.len() as f64 / 44_100. - 3.).abs() < 0.05,
            "{}",
            frames.len()
        );
        let middle = &frames[44_100..88_200];
        assert!((pitch(middle, 0, 44_100) - 440.).abs() < 3.);
        assert!((pitch(middle, 1, 44_100) - 880.).abs() < 3.);
        let loudest = middle.iter().map(|frame| frame[0]).fold(0., f32::max);
        assert!((0.45..0.55).contains(&loudest), "{loudest}");
        for block in &blocks {
            assert_eq!((block.rate, block.channels), (44_100, 2));
        }
        let bytes: usize = blocks.iter().map(|block| block.bytes).sum();
        assert!(bytes < TONE.len() && bytes > TONE.len() / 2);
        // Each block says where it is.
        assert_eq!(blocks[0].seconds, 0.);
        for pair in blocks.windows(2) {
            assert!((pair[1].seconds - pair[0].seconds - 1024. / 44_100.).abs() < 0.03);
        }
    }

    #[test]
    fn one_channel_is_for_both_ears() {
        let blocks = decode(&mut open(MONO));
        assert_eq!((blocks[5].rate, blocks[5].channels), (48_000, 1));
        assert!(blocks[5].frames.iter().any(|frame| frame[0] > 0.1));
        assert!(blocks[5].frames.iter().all(|frame| frame[0] == frame[1]));
        assert_eq!(stereo(&[]), [0., 0.]);
        assert_eq!(stereo(&[1., 2., 3.]), [1., 2.]);
    }

    #[test]
    fn seeking_goes_to_any_time() {
        let mut decoder = open(TONE);
        for seconds in [2.5, 0.5, 1.7, 0.] {
            assert!(decoder.seek(seconds).unwrap());
            let block = decoder.decode().unwrap().unwrap();
            assert!(
                (block.seconds - seconds).abs() < 0.05,
                "{} {seconds}",
                block.seconds
            );
        }
        assert!(!decoder.seek(100.).unwrap());
    }

    #[test]
    fn a_song_starts_with_the_block_before_a_time() {
        let blocks = decode(&mut open(TONE));
        let start = |seconds| {
            let mut decoder = open(TONE);
            let is_there = decoder.start_at(seconds).unwrap();
            is_there.then(|| decoder.decode().unwrap().unwrap().seconds)
        };
        for (seconds, expected) in [(0., Some(0.)), (0.001, Some(0.)), (100., None)] {
            assert_eq!(start(seconds), expected, "{seconds}");
        }
        for pair in blocks.windows(2) {
            let end = pair[0].seconds + pair[0].frames.len() as f64 / 44_100.;
            assert_eq!(start(end), Some(pair[0].seconds));
        }
    }

    #[test]
    fn broken_parts_are_skipped() {
        let mut bytes = TONE.to_vec();
        let middle = bytes.len() / 2;
        bytes[middle..middle + 40].fill(0xff);
        let mut decoder = Decoder::new(Box::new(Cursor::new(bytes))).unwrap();
        let blocks = decode(&mut decoder);
        assert!(blocks.len() > 100 && blocks.len() < decode(&mut open(TONE)).len());
    }

    #[test]
    fn other_files_are_refused() {
        let error = Decoder::new(Box::new(Cursor::new(b"not a song at all".to_vec())));
        assert_eq!(error.err().unwrap(), UNKNOWN);
    }

    /// Where those who want to read something wait.
    #[derive(Default)]
    pub struct Gate {
        pub is_shut: AtomicBool,
        pub visitors: AtomicUsize,
    }

    impl Gate {
        fn pass(&self) {
            self.visitors.fetch_add(1, Ordering::Relaxed);
            while self.is_shut.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }

    /// A file that cannot be read from a place on, and what is before that place.
    pub struct Broken(
        pub Cursor<&'static [u8]>,
        pub u64,
        pub ErrorKind,
        pub Arc<Gate>,
    );

    impl Read for Broken {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            if self.0.position() >= self.1 {
                self.3.pass();
                let reason = "YouTube did not send this song";
                return Err(std::io::Error::new(self.2, reason));
            }
            let size = buffer.len().min(1000);
            self.0.read(&mut buffer[..size])
        }
    }

    impl Seek for Broken {
        fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
            self.0.seek(to)
        }
    }

    impl MediaSource for Broken {
        fn is_seekable(&self) -> bool {
            true
        }

        fn byte_len(&self) -> Option<u64> {
            Some(self.0.get_ref().len() as u64)
        }
    }

    #[test]
    fn a_failure_to_read_keeps_its_words() {
        let error = |kind| {
            let broken = Broken(Cursor::new(TONE), 10_000, kind, Arc::default());
            let mut decoder = Decoder::new(Box::new(broken)).unwrap();
            loop {
                if let Err(error) = decoder.decode() {
                    return error;
                }
            }
        };
        assert_eq!(error(ErrorKind::Other), "YouTube did not send this song");
        // Only the words of the command are for people.
        assert_eq!(error(ErrorKind::InvalidData), UNKNOWN);
    }
}
