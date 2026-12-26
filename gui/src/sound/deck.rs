//! What plays now and next. A thread decodes songs ahead of time, and the sound server takes the
//! result when it needs it.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use symphonia::core::io::MediaSource;

use super::decoder::{Block, Decoder};
use super::equalizer::{Equalizer, Sliders};
use super::music::{Music, Song};
use super::{Frame, lock, spectrum};

/// How much is decoded ahead of time, in seconds.
const AHEAD: usize = 2;

/// Where songs come from.
pub trait Songs: Send + Sync {
    fn open(&self, song: &Song) -> Result<Box<dyn MediaSource>, String>;
}

impl Songs for Music {
    fn open(&self, song: &Song) -> Result<Box<dyn MediaSource>, String> {
        Self::open(self, song).map(|file| Box::new(file) as Box<dyn MediaSource>)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum State {
    #[default]
    Stopped,
    Playing,
    Paused,
}

/// What the player shows.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Status {
    pub state: State,
    /// The number that [`Deck::play`] or [`Deck::set_next`] gave to the song.
    pub turn: u64,
    pub seconds: f64,
    /// Thousands of bits and of frames per second.
    pub kilobits: u32,
    pub rate: u32,
    pub channels: usize,
    /// The song plays, but its sound has not arrived.
    pub waits: bool,
    /// Why it stopped, unless someone stopped it.
    pub end: Option<End>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum End {
    /// There was no next song.
    Finished,
    /// This song did not play.
    Failed(String),
    /// Nobody can hear anything.
    NoSound(String),
}

/// A decoded block and the turn it belongs to.
struct Queued {
    turn: u64,
    block: Block,
}

#[derive(Default)]
struct Inner {
    status: Status,
    /// Tells the threads of earlier songs that nobody needs them.
    session: u64,
    turns: u64,
    song: Song,
    next: Option<(u64, Song)>,
    queue: VecDeque<Queued>,
    /// How much of the first block was played.
    played: usize,
    /// The last song is decoded, or why it is not.
    end: Option<(u64, End)>,
    volume: f32,
    balance: f32,
    equalizer: Equalizer,
    /// The last frames that were played, for the picture.
    heard: VecDeque<Frame>,
    closed: bool,
}

pub struct Deck {
    songs: Arc<dyn Songs>,
    inner: Mutex<Inner>,
    changed: Condvar,
}

/// What the output has to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wanted {
    Silence,
    /// Sound with this many frames per second.
    Sound(u32),
    /// Nothing, ever again.
    Nothing,
}

impl Deck {
    #[must_use]
    pub fn new(songs: Arc<dyn Songs>) -> Arc<Self> {
        let inner = Inner {
            volume: 1.,
            ..Inner::default()
        };
        Arc::new(Self {
            songs,
            inner: Mutex::new(inner),
            changed: Condvar::new(),
        })
    }

    fn change(&self) -> MutexGuard<'_, Inner> {
        self.changed.notify_all();
        lock(&self.inner)
    }

    /// Plays a song from its start. Returns its number.
    pub fn play(self: &Arc<Self>, song: &Song) -> u64 {
        let mut inner = self.change();
        inner.turns += 1;
        let turn = inner.turns;
        inner.song = song.clone();
        inner.next = None;
        self.start(inner, turn, 0.);
        turn
    }

    fn start(self: &Arc<Self>, mut inner: MutexGuard<Inner>, turn: u64, seconds: f64) {
        inner.end_session();
        let paused = inner.status.state == State::Paused && inner.status.turn == turn;
        inner.status = Status {
            state: if paused {
                State::Paused
            } else {
                State::Playing
            },
            turn,
            seconds,
            waits: true,
            ..Status::default()
        };
        let (session, song) = (inner.session, inner.song.clone());
        drop(inner);
        let deck = Arc::clone(self);
        std::thread::spawn(move || deck.decode(session, turn, song, seconds));
    }

    /// Decides what plays after this song. Returns its number.
    pub fn set_next(&self, song: Option<Song>) -> u64 {
        let mut inner = self.change();
        inner.turns += 1;
        let turn = inner.turns;
        inner.next = song.map(|song| (turn, song));
        turn
    }

    pub fn pause(&self) {
        let mut inner = self.change();
        if inner.status.state == State::Playing {
            inner.status.state = State::Paused;
        }
    }

    pub fn resume(&self) {
        let mut inner = self.change();
        if inner.status.state == State::Paused {
            inner.status.state = State::Playing;
        }
    }

    pub fn stop(&self) {
        let mut inner = self.change();
        inner.end_session();
        inner.status = Status {
            turn: inner.status.turn,
            ..Status::default()
        };
    }

    /// Goes to a time in the song.
    pub fn seek(self: &Arc<Self>, seconds: f64) {
        let inner = self.change();
        if inner.status.state != State::Stopped {
            let turn = inner.status.turn;
            self.start(inner, turn, seconds.max(0.));
        }
    }

    /// `volume` goes from 0 to 1, and `balance` from -1 for the left to 1 for the right.
    pub fn set_volume(&self, volume: f32, balance: f32) {
        let mut inner = lock(&self.inner);
        (inner.volume, inner.balance) = (volume, balance);
    }

    pub fn set_equalizer(&self, is_on: bool, sliders: Sliders) {
        lock(&self.inner).equalizer.set(is_on, sliders);
    }

    pub fn status(&self) -> Status {
        lock(&self.inner).status.clone()
    }

    /// The last frames that were played, oldest first.
    pub fn heard(&self) -> Vec<Frame> {
        lock(&self.inner).heard.iter().copied().collect()
    }

    /// Stops everything for good.
    pub fn close(&self) {
        self.stop();
        self.change().closed = true;
    }

    /// Stops because nobody can hear anything.
    pub fn fail(&self, reason: String) {
        self.stop();
        self.change().status.end = Some(End::NoSound(reason));
    }

    /// Waits until the output has to do something else, or for this long.
    pub fn wait_for_change(&self, known: Wanted, patience: Duration) -> Wanted {
        let inner = lock(&self.inner);
        let same = |inner: &mut Inner| inner.wanted() == known;
        let waited = self.changed.wait_timeout_while(inner, patience, same);
        let (mut inner, _) = waited.unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.wanted()
    }

    /// Fills this with the next frames, for an output with this many per second.
    pub fn fill(&self, frames: &mut [Frame], rate: u32) {
        frames.fill(Frame::default());
        let mut inner = lock(&self.inner);
        let filled = inner.take(frames, rate);
        let frames = &mut frames[..filled];
        inner.equalizer.change(frames, rate);
        inner.remember(frames);
        let right = inner.volume * (1. + inner.balance).min(1.);
        let left = inner.volume * (1. - inner.balance).min(1.);
        for frame in frames {
            let [first, second] = *frame;
            *frame = [first * left, second * right].map(|sample| sample.clamp(-1., 1.));
        }
        drop(inner);
        self.changed.notify_all();
    }

    /// Decodes this song and the ones after it, until someone plays something else.
    fn decode(&self, session: u64, mut turn: u64, mut song: Song, mut seconds: f64) {
        loop {
            let end = match self.decode_song(session, turn, &song, seconds) {
                Ok(()) => End::Finished,
                Err(error) => End::Failed(error),
            };
            let mut inner = lock(&self.inner);
            if inner.session != session {
                return;
            }
            let next = inner.next.take().filter(|_| end == End::Finished);
            let Some(next) = next else {
                inner.end = Some((turn, end));
                inner.finish();
                drop(inner);
                self.changed.notify_all();
                return;
            };
            (turn, song) = next;
            seconds = 0.;
        }
    }

    fn decode_song(&self, session: u64, turn: u64, song: &Song, from: f64) -> Result<(), String> {
        let mut decoder = Decoder::new(self.songs.open(song)?)?;
        if from > 0. {
            decoder.seek(from)?;
        }
        while let Some(block) = decoder.decode()? {
            if !self.queue(session, turn, block) {
                break;
            }
        }
        Ok(())
    }

    /// Waits until there is room for a block. Returns false when nobody needs it anymore.
    fn queue(&self, session: u64, turn: u64, block: Block) -> bool {
        let inner = lock(&self.inner);
        let is_full = |inner: &mut Inner| inner.session == session && inner.is_full();
        let room = self.changed.wait_while(inner, is_full);
        let mut inner = room.unwrap_or_else(std::sync::PoisonError::into_inner);
        let is_needed = inner.session == session;
        if is_needed {
            inner.queue.push_back(Queued { turn, block });
            inner.status.waits = false;
        }
        drop(inner);
        self.changed.notify_all();
        is_needed
    }
}

impl Inner {
    fn end_session(&mut self) {
        self.session += 1;
        self.queue.clear();
        self.played = 0;
        self.end = None;
        self.heard.clear();
    }

    fn is_full(&self) -> bool {
        let first = self.queue.front().map_or(0, |queued| queued.block.rate);
        let frames: usize = self
            .queue
            .iter()
            .map(|queued| queued.block.frames.len())
            .sum();
        !self.queue.is_empty() && frames >= AHEAD * first as usize
    }

    fn wanted(&mut self) -> Wanted {
        match (self.closed, self.status.state, self.queue.front()) {
            (true, ..) => Wanted::Nothing,
            (_, State::Playing, Some(queued)) => Wanted::Sound(queued.block.rate),
            _ => Wanted::Silence,
        }
    }

    /// Moves frames out of the queue. Returns how many there were.
    fn take(&mut self, frames: &mut [Frame], rate: u32) -> usize {
        if self.status.state != State::Playing {
            return 0;
        }
        let mut filled = 0;
        while let Some(Queued { turn, block }) = self.queue.front() {
            if block.rate != rate {
                // The output changes first.
                break;
            }
            if self.status.turn != *turn {
                self.status.turn = *turn;
                self.status.end = None;
            }
            let rest = &block.frames[self.played..];
            let count = rest.len().min(frames.len() - filled);
            frames[filled..filled + count].copy_from_slice(&rest[..count]);
            filled += count;
            self.played += count;
            self.status.seconds = block.seconds + self.played as f64 / f64::from(rate);
            self.status.rate = rate;
            self.status.channels = block.channels;
            if filled == frames.len() && self.played < block.frames.len() {
                return filled;
            }
            self.status.kilobits = kilobits(self.queue.iter().map(|queued| &queued.block));
            self.queue.pop_front();
            self.played = 0;
        }
        self.finish();
        filled
    }

    /// Ends the last song when all of it was played.
    fn finish(&mut self) {
        if !self.queue.is_empty() {
            return;
        }
        self.status.waits = self.end.is_none();
        if let Some((turn, end)) = self.end.take() {
            self.status = Status {
                turn,
                end: Some(end),
                ..Status::default()
            };
        }
    }

    fn remember(&mut self, frames: &[Frame]) {
        self.heard.extend(frames);
        let old = self.heard.len().saturating_sub(spectrum::FRAMES);
        self.heard.drain(..old);
    }
}

/// How many bits these blocks need for each second, in thousands.
fn kilobits<'a>(blocks: impl Iterator<Item = &'a Block>) -> u32 {
    let (mut bytes, mut seconds) = (0, 0.);
    for block in blocks {
        bytes += block.bytes;
        seconds += block.frames.len() as f64 / f64::from(block.rate);
    }
    (bytes as f64 * 8. / 1000. / seconds).round() as u32
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use crate::sound::decoder::tests::{MONO, TONE};
    use fake_youtube::eventually;
    use std::io::Cursor;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Songs with the ID `tone` or `mono`. Others do not exist.
    #[derive(Default)]
    pub struct Shelf {
        /// Nothing arrives while this is true.
        pub is_slow: AtomicBool,
    }

    impl Songs for Shelf {
        fn open(&self, song: &Song) -> Result<Box<dyn MediaSource>, String> {
            while self.is_slow.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
            }
            match song.id.as_str() {
                "tone" => Ok(Box::new(Cursor::new(TONE))),
                "mono" => Ok(Box::new(Cursor::new(MONO))),
                id => Err(format!("There is no {id}")),
            }
        }
    }

    pub fn song(id: &str) -> Song {
        Song {
            id: id.into(),
            title: id.into(),
            ..Song::default()
        }
    }

    fn deck() -> Arc<Deck> {
        Deck::new(Arc::new(Shelf::default()))
    }

    /// Waits for sound and takes this many seconds of it.
    fn hear(deck: &Deck, seconds: f64, rate: u32) -> Vec<Frame> {
        let mut heard = Vec::new();
        let count = (seconds * f64::from(rate)) as usize;
        while heard.len() < count {
            let mut frames = vec![[9.; 2]; 441.min(count - heard.len())];
            eventually("sound", || lock(&deck.inner).has(frames.len()));
            deck.fill(&mut frames, rate);
            heard.extend(frames);
        }
        heard
    }

    impl Inner {
        /// Whether this many frames are there, or no more will come.
        fn has(&self, count: usize) -> bool {
            let queued: usize = self
                .queue
                .iter()
                .map(|queued| queued.block.frames.len())
                .sum();
            let is_moving = self.status.state == State::Playing && self.end.is_none();
            !is_moving || queued >= self.played + count
        }
    }

    fn loudest(frames: &[Frame], ear: usize) -> f32 {
        frames
            .iter()
            .map(|frame| frame[ear].abs())
            .fold(0., f32::max)
    }

    #[test]
    fn a_song_plays_to_its_end() {
        let deck = deck();
        assert_eq!(deck.status(), Status::default());
        assert_eq!(hear(&deck, 0.1, 44_100), vec![[0.; 2]; 4410]);
        let turn = deck.play(&song("tone"));
        assert_eq!(deck.status().turn, turn);
        let frames = hear(&deck, 1., 44_100);
        assert!(loudest(&frames[22_050..], 0) > 0.4);
        let status = deck.status();
        assert_eq!(status.state, State::Playing);
        assert!((status.seconds - 1.).abs() < 0.03, "{status:?}");
        assert_eq!((status.rate, status.channels), (44_100, 2));
        assert!((60..140).contains(&status.kilobits), "{status:?}");
        assert_eq!(deck.heard().len(), spectrum::FRAMES);
        assert_eq!(deck.heard(), frames[44_100 - spectrum::FRAMES..]);

        hear(&deck, 2.5, 44_100);
        let status = deck.status();
        assert_eq!((status.state, status.turn), (State::Stopped, turn));
        assert_eq!(status.end, Some(End::Finished));
        assert_eq!(status.seconds, 0.);
    }

    #[test]
    fn the_next_song_follows_without_a_gap() {
        let deck = deck();
        let first = deck.play(&song("tone"));
        deck.set_next(Some(song("missing")));
        let next = deck.set_next(Some(song("tone")));
        assert!(next > first);
        let frames = hear(&deck, 5., 44_100);
        for part in frames[2000..].as_chunks::<4410>().0 {
            assert!(loudest(part, 0) > 0.3);
        }
        let status = deck.status();
        assert_eq!(status.turn, next);
        assert!((status.seconds - 2.).abs() < 0.1, "{status:?}");
        // Seeking stays in the second song.
        deck.seek(1.);
        assert_eq!(deck.status().turn, next);
        hear(&deck, 0.5, 44_100);
        assert!((deck.status().seconds - 1.5).abs() < 0.05);
    }

    #[test]
    fn someone_can_change_the_next_song() {
        let deck = deck();
        deck.play(&song("tone"));
        deck.set_next(Some(song("tone")));
        deck.set_next(None);
        hear(&deck, 3.5, 44_100);
        assert_eq!(deck.status().end, Some(End::Finished));
    }

    #[test]
    fn a_song_with_another_rate_needs_another_output() {
        let deck = deck();
        deck.play(&song("tone"));
        let next = deck.set_next(Some(song("mono")));
        let sound = |rate| deck.wait_for_change(Wanted::Sound(rate), Duration::ZERO);
        eventually("sound", || sound(0) == Wanted::Sound(44_100));
        eventually("the second song", || {
            let mut frames = [[0.; 2]; 441];
            deck.fill(&mut frames, 44_100);
            sound(0) == Wanted::Sound(48_000)
        });
        assert_eq!(hear(&deck, 0.1, 44_100), vec![[0.; 2]; 4410]);
        assert_ne!(deck.status().turn, next);
        let frames = hear(&deck, 0.5, 48_000);
        assert!(loudest(&frames, 1) > 0.3);
        let status = deck.status();
        assert_eq!(
            (status.turn, status.rate, status.channels),
            (next, 48_000, 1)
        );
    }

    #[test]
    fn a_pause_keeps_the_place() {
        let deck = deck();
        deck.play(&song("tone"));
        hear(&deck, 1., 44_100);
        deck.pause();
        let paused = deck.status();
        assert_eq!(paused.state, State::Paused);
        assert_eq!(hear(&deck, 0.5, 44_100), vec![[0.; 2]; 22_050]);
        assert_eq!(deck.status(), paused);
        // The time can change meanwhile.
        deck.seek(2.);
        assert_eq!(deck.status().state, State::Paused);
        assert_eq!(deck.status().seconds, 2.);
        deck.resume();
        hear(&deck, 0.1, 44_100);
        assert!((deck.status().seconds - 2.1).abs() < 0.05);
        // Another song starts at once.
        deck.pause();
        deck.play(&song("tone"));
        assert_eq!(deck.status().state, State::Playing);
    }

    #[test]
    fn a_stop_ends_everything() {
        let deck = deck();
        let turn = deck.play(&song("tone"));
        hear(&deck, 1., 44_100);
        deck.stop();
        let stopped = Status {
            turn,
            ..Status::default()
        };
        assert_eq!(deck.status(), stopped);
        assert!(deck.heard().is_empty());
        for change in [Deck::pause, Deck::resume] {
            change(&deck);
            assert_eq!(deck.status(), stopped);
        }
        deck.seek(1.);
        assert_eq!(deck.status(), stopped);
        assert_eq!(hear(&deck, 0.1, 44_100), vec![[0.; 2]; 4410]);
    }

    #[test]
    fn a_song_that_fails_says_why() {
        let deck = deck();
        let turn = deck.play(&song("missing"));
        deck.set_next(Some(song("tone")));
        eventually("the end", || deck.status().state == State::Stopped);
        let status = deck.status();
        assert_eq!(status.turn, turn);
        assert_eq!(status.end, Some(End::Failed("There is no missing".into())));

        // The one before it plays to its end first.
        deck.play(&song("mono"));
        let next = deck.set_next(Some(song("missing")));
        hear(&deck, 0.9, 48_000);
        assert_eq!(deck.status().state, State::Playing);
        hear(&deck, 0.5, 48_000);
        let status = deck.status();
        assert_eq!(status.end, Some(End::Failed("There is no missing".into())));
        assert_eq!(status.turn, next);
    }

    #[test]
    fn a_slow_song_can_be_replaced() {
        let shelf = Arc::new(Shelf::default());
        shelf.is_slow.store(true, Ordering::Relaxed);
        let deck = Deck::new(Arc::clone(&shelf) as Arc<dyn Songs>);
        deck.play(&song("missing"));
        assert!(deck.status().waits);
        let mut frames = [[9.; 2]; 100];
        deck.fill(&mut frames, 44_100);
        assert_eq!(frames, [[0.; 2]; 100]);
        assert!(deck.status().waits);
        assert_eq!(deck.status().state, State::Playing);
        let turn = deck.play(&song("tone"));
        shelf.is_slow.store(false, Ordering::Relaxed);
        hear(&deck, 1., 44_100);
        assert_eq!(deck.status().turn, turn);
    }

    #[test]
    fn only_a_part_is_decoded_ahead_of_time() {
        let deck = deck();
        deck.play(&song("tone"));
        let queued = || -> usize {
            let inner = lock(&deck.inner);
            inner
                .queue
                .iter()
                .map(|queued| queued.block.frames.len())
                .sum()
        };
        eventually("a full queue", || queued() >= 88_200);
        std::thread::sleep(Duration::from_millis(20));
        assert!(queued() < 88_200 + 1024);
        hear(&deck, 0.5, 44_100);
        eventually("a full queue", || queued() >= 88_200);
    }

    #[test]
    fn volume_and_balance_change_what_is_heard() {
        let deck = deck();
        deck.play(&song("tone"));
        let full = hear(&deck, 0.5, 44_100);
        let full = [loudest(&full[8000..], 0), loudest(&full[8000..], 1)];
        for (volume, balance, left, right) in [
            (0.5, 0., 0.5, 0.5),
            (1., -1., 1., 0.),
            (1., 0.5, 0.5, 1.),
            (0.5, 0.5, 0.25, 0.5),
            (0., 0., 0., 0.),
        ] {
            deck.set_volume(volume, balance);
            let frames = hear(&deck, 0.2, 44_100);
            for (ear, expected) in [(0, left), (1, right)] {
                let heard = loudest(&frames, ear) / full[ear];
                assert!(
                    (heard - expected).abs() < 0.03,
                    "{volume} {balance}: {heard}"
                );
            }
            // The picture does not depend on the volume.
            assert!(loudest(&deck.heard(), 0) > 0.4);
        }
        deck.set_volume(1., 0.);
        let loud = Sliders {
            preamp: 12.,
            ..Sliders::default()
        };
        deck.set_equalizer(true, loud);
        let frames = hear(&deck, 0.2, 44_100);
        assert_eq!(loudest(&frames, 0), 1.);
        assert!(loudest(&deck.heard(), 0) > 1.5);
    }

    #[test]
    fn the_output_knows_what_to_do() {
        let deck = deck();
        let now = |known| deck.wait_for_change(known, Duration::ZERO);
        assert_eq!(now(Wanted::Silence), Wanted::Silence);
        deck.play(&song("tone"));
        let long = Duration::from_secs(20);
        assert_eq!(
            deck.wait_for_change(Wanted::Silence, long),
            Wanted::Sound(44_100)
        );
        deck.pause();
        assert_eq!(now(Wanted::Sound(44_100)), Wanted::Silence);
        deck.resume();
        assert_eq!(now(Wanted::Silence), Wanted::Sound(44_100));
        deck.fail("Too quiet".into());
        assert_eq!(deck.status().end, Some(End::NoSound("Too quiet".into())));
        assert_eq!(now(Wanted::Sound(44_100)), Wanted::Silence);
        deck.close();
        assert_eq!(deck.wait_for_change(Wanted::Silence, long), Wanted::Nothing);
    }
}
