//! What plays now and next. A thread decodes songs ahead of time, and the sound server takes the
//! result when it needs it.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use symphonia::core::io::MediaSource;

use super::decoder::{Block, Decoder};
use super::equalizer::{Equalizer, Sliders};
use super::music::{Music, Song};
use super::output::LATENCY;
use super::{Frame, lock, spectrum};

/// How much is decoded ahead of time, in seconds.
const AHEAD: usize = 2;
/// After a song has waited for its sound, it goes on when this part of a second is there.
const ENOUGH: u32 = 2;
/// How exact the time of a block is, in seconds.
const ROUNDING: f64 = 0.001;
/// How long the music gets quieter before it stops, in seconds.
const FADE: f32 = 2.;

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
    /// Tells the output that nobody wants what came before.
    session: u64,
    /// The thread that decodes. Earlier ones end when they see another number here.
    thread: u64,
    turns: u64,
    /// What someone hears now.
    song: Song,
    /// What comes after it, unless a thread already works on that.
    next: Option<(u64, Song)>,
    /// What comes after it, as soon as a thread works on that.
    ahead: Option<(u64, Song)>,
    queue: VecDeque<Queued>,
    /// How much of the first block was played.
    played: usize,
    /// The last song is decoded, or why it is not.
    end: Option<(u64, End)>,
    volume: f32,
    balance: f32,
    equalizer: Equalizer,
    /// How much is left of the music that gets quieter, from 1 to 0.
    fade: Option<f32>,
    /// The last frames that the output took, for the picture, and when it took them.
    taken: VecDeque<Frame>,
    taken_at: Option<Instant>,
    /// Tells the output that there may be new frames.
    waker: Option<Waker>,
    closed: bool,
}

pub struct Deck {
    songs: Arc<dyn Songs>,
    inner: Mutex<Inner>,
    changed: Condvar,
}

/// What the output has to do.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Wanted {
    /// When this changes, nobody wants to hear what came before.
    pub session: u64,
    pub action: Action,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Action {
    /// There is nothing to play, at least for now.
    #[default]
    Rest,
    /// Stops in the middle, and goes on from there later.
    Pause,
    /// Sound with this many frames per second.
    Sound(u32),
    /// Nothing, ever again.
    End,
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

    /// Lets others look at the deck as soon as the caller has changed it.
    fn change(&self) -> MutexGuard<'_, Inner> {
        let mut inner = lock(&self.inner);
        self.tell(&mut inner);
        inner
    }

    fn tell(&self, inner: &mut Inner) {
        self.changed.notify_all();
        if let Some(waker) = inner.waker.take() {
            waker.wake();
        }
    }

    /// Plays a song from its start. Returns its number.
    pub fn play(self: &Arc<Self>, song: &Song) -> u64 {
        let mut inner = self.change();
        inner.turns += 1;
        let turn = inner.turns;
        inner.song = song.clone();
        (inner.next, inner.ahead) = (None, None);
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
        // The new thread gets there again.
        let ahead = inner.ahead.take();
        inner.next = ahead.or_else(|| inner.next.take());
        let (thread, song) = (inner.thread, inner.song.clone());
        drop(inner);
        let deck = Arc::clone(self);
        std::thread::spawn(move || {
            let end = deck.decode_song(thread, turn, &song, seconds);
            deck.decode_next(thread, turn, end);
        });
    }

    /// Decides what plays after the song with the number `turn`. Returns the number of the next
    /// one, or nothing when `turn` is over.
    pub fn set_next(self: &Arc<Self>, turn: u64, song: Option<Song>) -> Option<u64> {
        let mut inner = self.change();
        if inner.status.turn != turn {
            return None;
        }
        let ahead = inner.ahead.as_ref();
        if let Some((next, _)) = ahead.filter(|(_, ahead)| song.as_ref() == Some(ahead)) {
            return Some(*next);
        }
        inner.turns += 1;
        let next = inner.turns;
        inner.next = song.map(|song| (next, song));
        let is_decoded = matches!(inner.end, Some((_, End::Finished)));
        if inner.ahead.take().is_some() || is_decoded {
            // All of this song is there, and maybe a part of another one that nobody wants now.
            inner.queue.retain(|queued| queued.turn == turn);
            inner.end = None;
            inner.thread += 1;
            let (deck, thread) = (Arc::clone(self), inner.thread);
            std::thread::spawn(move || deck.decode_next(thread, turn, End::Finished));
        }
        Some(next)
    }

    pub fn pause(&self) {
        let mut inner = self.change();
        inner.fade = None;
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
        self.change().stop();
    }

    /// Makes the music quieter, and stops it then.
    pub fn fade_out(&self) {
        let mut inner = self.change();
        if inner.status.state == State::Playing && !inner.status.waits {
            inner.fade.get_or_insert(1.);
        } else {
            // Nobody hears anything.
            inner.stop();
        }
    }

    /// Whether the music gets quieter and stops then.
    pub fn is_fading(&self) -> bool {
        lock(&self.inner).fade.is_some()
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

    /// The turn of the current song, and the moment in seconds that someone hears now. Before zero,
    /// nobody hears this song yet.
    pub fn position(&self, now: Instant) -> (u64, f64) {
        let inner = lock(&self.inner);
        let seconds = inner.status.seconds - inner.lag(now);
        (inner.status.turn, seconds)
    }

    /// The last frames that someone could hear by now, oldest first.
    pub fn heard(&self, now: Instant) -> Vec<Frame> {
        lock(&self.inner).heard(now)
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
        let (inner, _) = waited.unwrap_or_else(std::sync::PoisonError::into_inner);
        inner.wanted()
    }

    /// Moves the next frames to the output, which plays this many per second. Returns how many
    /// there were. Without any, it wakes the output when it is worth another look.
    pub fn poll(&self, context: &Context<'_>, frames: &mut [Frame], rate: u32) -> Poll<usize> {
        let mut inner = lock(&self.inner);
        let count = inner.take(frames, rate);
        // There may be room for the next block now, or the last song is over.
        self.changed.notify_all();
        if count == 0 {
            inner.waker = Some(context.waker().clone());
            return Poll::Pending;
        }
        let frames = &mut frames[..count];
        inner.equalizer.change(frames, rate);
        inner.remember(frames, rate);
        let right = inner.volume * (1. + inner.balance).min(1.);
        let left = inner.volume * (1. - inner.balance).min(1.);
        for frame in frames {
            // Ears need less than half the sound for half the volume.
            let part = inner.fade.map_or(1., |rest| rest.max(0.).powi(2));
            let [first, second] = *frame;
            *frame = [first * left, second * right].map(|sample| (sample * part).clamp(-1., 1.));
            inner.fade = inner.fade.map(|rest| rest - 1. / (FADE * rate as f32));
        }
        if inner.fade.is_some_and(|rest| rest <= 0.) {
            inner.stop();
            self.tell(&mut inner);
        }
        Poll::Ready(count)
    }

    /// Decodes what comes after a song, until someone plays something else.
    fn decode_next(&self, thread: u64, mut turn: u64, mut end: End) {
        while let Some((next, song)) = self.finish_song(thread, turn, end) {
            turn = next;
            end = self.decode_song(thread, turn, &song, 0.);
        }
    }

    /// All of this song is decoded, or it cannot be. Returns the next one.
    fn finish_song(&self, thread: u64, turn: u64, end: End) -> Option<(u64, Song)> {
        let mut inner = lock(&self.inner);
        if inner.thread != thread {
            return None;
        }
        let next = inner.next.take().filter(|_| end == End::Finished);
        if next.is_some() {
            inner.ahead.clone_from(&next);
        } else {
            // This song can still be ahead of the one that is heard.
            inner.end = Some((turn, end));
            inner.status.waits = false;
            inner.finish();
            self.tell(&mut inner);
        }
        next
    }

    fn decode_song(&self, thread: u64, turn: u64, song: &Song, from: f64) -> End {
        match self.queue_song(thread, turn, song, from) {
            Ok(()) => End::Finished,
            Err(error) => End::Failed(error),
        }
    }

    fn queue_song(&self, thread: u64, turn: u64, song: &Song, from: f64) -> Result<(), String> {
        let mut reached = from;
        let decoder = Decoder::new(self.songs.open(song)?)?;
        self.queue_rest(thread, turn, decoder, &mut reached)
            .or_else(|error| {
                if lock(&self.inner).thread != thread {
                    // Nobody wants to hear the rest.
                    return Err(error);
                }
                // YouTube can begin to send the song in another format, which is another file. Or
                // the network was gone for a moment.
                let decoder = Decoder::new(self.songs.open(song)?)?;
                self.queue_rest(thread, turn, decoder, &mut reached)
            })
    }

    /// Queues a song from the time that was `reached`, and moves that on.
    fn queue_rest(
        &self,
        thread: u64,
        turn: u64,
        mut decoder: Decoder,
        reached: &mut f64,
    ) -> Result<(), String> {
        let is_there = decoder.start_at(*reached)?;
        while is_there && let Some(block) = decoder.decode()? {
            if block.seconds + ROUNDING < *reached {
                continue;
            }
            *reached = block.seconds + block.frames.len() as f64 / f64::from(block.rate);
            if !self.queue(thread, turn, block) {
                break;
            }
        }
        Ok(())
    }

    /// Waits until there is room for a block. Returns false when nobody needs it anymore.
    fn queue(&self, thread: u64, turn: u64, block: Block) -> bool {
        let inner = lock(&self.inner);
        let is_full = |inner: &mut Inner| inner.thread == thread && inner.is_full();
        let room = self.changed.wait_while(inner, is_full);
        let mut inner = room.unwrap_or_else(std::sync::PoisonError::into_inner);
        let is_needed = inner.thread == thread;
        if is_needed {
            let enough = (block.rate / ENOUGH) as usize;
            inner.queue.push_back(Queued { turn, block });
            inner.status.waits &= inner.queued() < enough;
            self.tell(&mut inner);
        }
        is_needed
    }
}

impl Inner {
    fn stop(&mut self) {
        self.end_session();
        (self.next, self.ahead) = (None, None);
        self.status = Status {
            turn: self.status.turn,
            ..Status::default()
        };
    }

    fn end_session(&mut self) {
        self.fade = None;
        self.session += 1;
        self.thread += 1;
        self.queue.clear();
        self.played = 0;
        self.end = None;
        self.taken.clear();
        self.taken_at = None;
    }

    /// How many frames are ready.
    fn queued(&self) -> usize {
        let blocks = self.queue.iter().map(|queued| queued.block.frames.len());
        blocks.sum::<usize>() - self.played
    }

    fn is_full(&self) -> bool {
        let first = self.queue.front();
        first.is_some_and(|first| self.queued() >= AHEAD * first.block.rate as usize)
    }

    fn wanted(&self) -> Wanted {
        let next = self.queue.front().filter(|_| !self.status.waits);
        let action = match (self.closed, self.status.state, next) {
            (true, ..) => Action::End,
            (_, State::Paused, _) => Action::Pause,
            (_, State::Playing, Some(queued)) => Action::Sound(queued.block.rate),
            _ => Action::Rest,
        };
        Wanted {
            session: self.session,
            action,
        }
    }

    /// Moves frames out of the queue. Returns how many there were.
    fn take(&mut self, frames: &mut [Frame], rate: u32) -> usize {
        if self.status.state != State::Playing || self.status.waits {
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
                self.song = self.ahead.take().map(|(_, song)| song).unwrap_or_default();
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
            self.ahead = None;
            // Someone has already stopped it.
            let is_wanted = self.fade.take().is_none();
            self.status = Status {
                turn,
                end: is_wanted.then_some(end),
                ..Status::default()
            };
        }
    }

    fn remember(&mut self, frames: &[Frame], rate: u32) {
        self.taken.extend(frames);
        self.taken_at = Some(Instant::now());
        let needed = spectrum::FRAMES + (LATENCY * f64::from(rate)) as usize;
        let old = self.taken.len().saturating_sub(needed);
        self.taken.drain(..old);
    }

    /// How many seconds of what the output has are not heard yet.
    fn lag(&self, now: Instant) -> f64 {
        self.taken_at.map_or(0., |then| {
            let since = now.saturating_duration_since(then);
            (LATENCY - since.as_secs_f64()).max(0.)
        })
    }

    fn heard(&self, now: Instant) -> Vec<Frame> {
        let unheard = (self.lag(now) * f64::from(self.status.rate)) as usize;
        let end = self.taken.len().saturating_sub(unheard);
        let start = end.saturating_sub(spectrum::FRAMES);
        self.taken.range(start..end).copied().collect()
    }
}

/// The bit rates that songs are made with, in thousands of bits per second.
const BIT_RATES: [u32; 14] = [
    32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320,
];

/// The bit rate that these blocks were made with. What they really need is a bit more or less all
/// the time, and nobody wants to see a number that never stands still.
fn kilobits<'a>(blocks: impl Iterator<Item = &'a Block>) -> u32 {
    let (mut bytes, mut seconds) = (0, 0.);
    for block in blocks {
        bytes += block.bytes;
        seconds += block.frames.len() as f64 / f64::from(block.rate);
    }
    let needed = (bytes as f64 * 8. / 1000. / seconds).round() as u32;
    let rates = BIT_RATES.into_iter();
    rates
        .min_by_key(|rate| rate.abs_diff(needed))
        .unwrap_or_default()
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use crate::sound::decoder::tests::{Broken, Gate, MONO, TONE};
    use fake_youtube::eventually;
    use std::io::{Cursor, ErrorKind};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    /// Songs with the ID `tone` or `mono`, and `broken`, which is a tone that cannot be read to its
    /// end. Others do not exist.
    #[derive(Default)]
    pub struct Shelf {
        /// Nothing arrives while this is true.
        pub is_slow: AtomicBool,
        /// The next song that someone opens cannot be read to its end.
        pub is_torn: AtomicBool,
        /// Before the part that cannot be read.
        gate: Arc<Gate>,
        opened: AtomicUsize,
    }

    impl Songs for Shelf {
        fn open(&self, song: &Song) -> Result<Box<dyn MediaSource>, String> {
            while self.is_slow.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
            }
            self.opened.fetch_add(1, Ordering::Relaxed);
            let is_torn = self.is_torn.swap(false, Ordering::Relaxed);
            match song.id.as_str() {
                id if is_torn || id == "broken" => {
                    let middle = TONE.len() as u64 / 2;
                    let gate = Arc::clone(&self.gate);
                    let file = Broken(Cursor::new(TONE), middle, ErrorKind::Other, gate);
                    Ok(Box::new(file))
                }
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

    /// Decides what comes after the song that is heard.
    pub fn set_next(deck: &Arc<Deck>, song: Option<Song>) -> u64 {
        deck.set_next(deck.status().turn, song).unwrap()
    }

    /// What the output does. Returns how many frames there were.
    fn fill(deck: &Deck, frames: &mut [Frame], rate: u32) -> usize {
        let context = Context::from_waker(Waker::noop());
        match deck.poll(&context, frames, rate) {
            Poll::Ready(count) => count,
            Poll::Pending => 0,
        }
    }

    /// The last frames that the output took, as soon as they are heard.
    fn heard(deck: &Deck) -> Vec<Frame> {
        deck.heard(Instant::now() + Duration::from_secs(1))
    }

    /// Waits for sound and takes this many seconds of it.
    pub fn hear(deck: &Deck, seconds: f64, rate: u32) -> Vec<Frame> {
        let mut heard = Vec::new();
        let count = (seconds * f64::from(rate)) as usize;
        while heard.len() < count {
            let mut frames = vec![[9.; 2]; 441.min(count - heard.len())];
            eventually("sound", || lock(&deck.inner).has(frames.len()));
            let filled = fill(deck, &mut frames, rate);
            frames[filled..].fill([0.; 2]);
            heard.extend(frames);
        }
        heard
    }

    /// The output took the last sound at this time. A test can have a clock of its own.
    pub fn take_at(deck: &Deck, now: Instant) {
        lock(&deck.inner).taken_at = Some(now);
    }

    /// Listens for this many seconds, to each song with its own rate.
    pub fn listen(deck: &Deck, seconds: f64) {
        for _ in 0..(seconds * 10.).round() as usize {
            let mut action = Action::Rest;
            eventually("sound", || {
                let wanted = deck.wait_for_change(Wanted::default(), Duration::ZERO);
                action = wanted.action;
                action != Action::Rest || deck.status().state == State::Stopped
            });
            if let Action::Sound(rate) = action {
                hear(deck, 0.1, rate);
            }
        }
    }

    impl Inner {
        /// Whether this many frames are there, or no more will come.
        fn has(&self, count: usize) -> bool {
            let is_moving = self.status.state == State::Playing && self.end.is_none();
            !is_moving || (self.queued() >= count && !self.status.waits)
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
        assert!((64..=128).contains(&status.kilobits), "{status:?}");
        assert_eq!(heard(&deck).len(), spectrum::FRAMES);
        assert_eq!(heard(&deck), frames[44_100 - spectrum::FRAMES..]);

        hear(&deck, 2.5, 44_100);
        let status = deck.status();
        assert_eq!((status.state, status.turn), (State::Stopped, turn));
        assert_eq!(status.end, Some(End::Finished));
        assert_eq!(status.seconds, 0.);
    }

    #[test]
    fn the_bit_rate_stands_still() {
        let block = |bytes| Block {
            frames: vec![[0.; 2]; 44_100],
            rate: 44_100,
            bytes,
            ..Block::default()
        };
        // Two seconds of a song that needs 255, 256 and 257 thousand bits.
        for bytes in [31_875, 32_000, 32_125] {
            assert_eq!(kilobits([block(bytes), block(bytes)].iter()), 256);
        }
        assert_eq!(kilobits([block(16_125), block(16_000)].iter()), 128);
        assert_eq!(kilobits([block(100)].iter()), 32);
        assert_eq!(kilobits([block(1_000_000)].iter()), 320);
    }

    #[test]
    fn the_output_can_take_all_that_is_left_of_a_block() {
        let deck = deck();
        deck.play(&song("tone"));
        eventually("sound", || lock(&deck.inner).queued() > 9000);
        let first = |deck: &Deck| lock(&deck.inner).queue[0].block.frames.len();
        let length = first(&deck);
        let before = lock(&deck.inner).queue[1].block.frames.clone();
        assert_eq!(hear(&deck, length as f64 / 44_100., 44_100).len(), length);
        assert_eq!(lock(&deck.inner).played, 0);
        // The next one begins with its first frame.
        let second = lock(&deck.inner).queue[0].block.seconds;
        let next = hear(&deck, 0.01, 44_100);
        assert_eq!(deck.status().seconds, second + 0.01);
        assert_eq!(first(&deck), before.len());
        assert_eq!(next[..], before[..441]);
    }

    #[test]
    fn the_next_song_follows_without_a_gap() {
        let deck = deck();
        let first = deck.play(&song("tone"));
        set_next(&deck, Some(song("missing")));
        let next = set_next(&deck, Some(song("tone")));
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
    fn a_song_goes_on_when_its_file_changes() {
        let whole = deck();
        whole.play(&song("tone"));
        let whole = hear(&whole, 3., 44_100);
        for start in [0, 2] {
            let shelf = Arc::new(Shelf::default());
            let deck = Deck::new(shelf.clone());
            shelf.is_torn.store(start == 0, Ordering::Relaxed);
            let turn = deck.play(&song("tone"));
            if start > 0 {
                // This one starts in the part that is missing.
                hear(&deck, 0.1, 44_100);
                shelf.is_torn.store(true, Ordering::Relaxed);
                deck.seek(f64::from(start));
            }
            let frames = hear(&deck, 2.9 - f64::from(start), 44_100);
            // Nothing is missing, and nothing comes twice. Seeking goes to the next whole block.
            let first = (start as usize * 44_100).next_multiple_of(1024);
            let pairs = frames.iter().zip(&whole[first..]);
            let different = pairs.filter(|(a, b)| (a[0] - b[0]).abs() > 0.01).count();
            assert_eq!(different, 0, "{start}");
            let status = deck.status();
            assert_eq!((status.turn, status.state), (turn, State::Playing));
        }
    }

    #[test]
    fn a_time_a_moment_after_the_start_of_a_block_is_its_start() {
        let deck = deck();
        deck.play(&song("tone"));
        hear(&deck, 1., 44_100);
        let block = lock(&deck.inner).queue[0].block.seconds;
        deck.seek(block + ROUNDING);
        eventually("sound", || !lock(&deck.inner).queue.is_empty());
        assert_eq!(lock(&deck.inner).queue[0].block.seconds, block);
    }

    #[test]
    fn a_song_fails_when_the_rest_never_arrives() {
        for start in [0., 2.] {
            let deck = deck();
            deck.play(&song("broken"));
            deck.seek(start);
            eventually("the failure", || {
                hear(&deck, 0.1, 44_100);
                deck.status().state == State::Stopped
            });
            let failure = End::Failed("YouTube did not send this song".into());
            assert_eq!(deck.status().end, Some(failure));
        }
    }

    #[test]
    fn a_broken_song_that_nobody_wants_is_not_opened_again() {
        let shelf = Arc::new(Shelf::default());
        shelf.gate.is_shut.store(true, Ordering::Relaxed);
        let deck = Deck::new(shelf.clone());
        deck.play(&song("broken"));
        let visitors = || shelf.gate.visitors.load(Ordering::Relaxed);
        eventually("the second half", || visitors() == 1);
        deck.play(&song("tone"));
        shelf.gate.is_shut.store(false, Ordering::Relaxed);
        hear(&deck, 0.5, 44_100);
        // The thread of the first song keeps the deck until it ends.
        eventually("the end", || Arc::strong_count(&deck) == 2);
        assert_eq!(shelf.opened.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn someone_can_change_the_next_song() {
        let deck = deck();
        deck.play(&song("tone"));
        set_next(&deck, Some(song("tone")));
        set_next(&deck, None);
        hear(&deck, 3.5, 44_100);
        assert_eq!(deck.status().end, Some(End::Finished));
    }

    /// Plays `tone` until the thread decodes the song after it. Returns the numbers of both.
    fn almost_over(deck: &Arc<Deck>, next: &str) -> (u64, u64) {
        let first = deck.play(&song("tone"));
        let next = set_next(deck, Some(song(next)));
        hear(deck, 2.5, 44_100);
        let is_ahead = |inner: &Inner| inner.queue.back().is_some_and(|last| last.turn == next);
        eventually("the next song", || is_ahead(&lock(&deck.inner)));
        assert_eq!(deck.status().turn, first);
        (first, next)
    }

    #[test]
    fn seeking_stays_in_the_song_that_is_heard() {
        let deck = deck();
        let (first, next) = almost_over(&deck, "mono");
        // Back in the first one, which still has the same song after it.
        deck.seek(2.);
        listen(&deck, 0.5);
        assert_eq!(deck.status().turn, first);
        listen(&deck, 0.8);
        assert_eq!(deck.status().turn, next);
        deck.seek(0.2);
        listen(&deck, 0.3);
        let status = deck.status();
        assert_eq!((status.turn, status.channels), (next, 1), "{status:?}");
        assert!((status.seconds - 0.5).abs() < 0.05, "{status:?}");
    }

    #[test]
    fn the_next_song_can_change_when_it_is_already_decoded() {
        let deck = deck();
        let (first, next) = almost_over(&deck, "mono");
        assert_eq!(set_next(&deck, Some(song("mono"))), next);
        let other = set_next(&deck, Some(song("tone")));
        assert!(other > next);
        let frames = hear(&deck, 1.5, 44_100);
        for part in frames.as_chunks::<4410>().0 {
            assert!(loudest(part, 1) > 0.1);
        }
        let status = deck.status();
        assert_eq!((status.turn, status.channels), (other, 2));

        let (last, next) = almost_over(&deck, "tone");
        assert!(last > first && next > last);
        set_next(&deck, None);
        hear(&deck, 1., 44_100);
        let status = deck.status();
        assert_eq!((status.turn, status.end), (last, Some(End::Finished)));
    }

    #[test]
    fn a_song_can_follow_one_that_is_already_decoded() {
        let deck = deck();
        let turn = deck.play(&song("mono"));
        eventually("the end", || lock(&deck.inner).end.is_some());
        let next = set_next(&deck, Some(song("tone")));
        listen(&deck, 1.5);
        assert_eq!(deck.status().turn, next);
        assert_eq!(deck.status().state, State::Playing);
        // Nobody can decide what comes after a song that is over.
        assert_eq!(deck.set_next(turn, Some(song("mono"))), None);
        assert_eq!(set_next(&deck, None), next + 1);
    }

    #[test]
    fn a_slow_song_that_nobody_wants_anymore_stays_away() {
        let shelf = Arc::new(Shelf::default());
        let deck = Deck::new(shelf.clone());
        deck.play(&song("tone"));
        set_next(&deck, Some(song("mono")));
        eventually("sound", || !lock(&deck.inner).queue.is_empty());
        shelf.is_slow.store(true, Ordering::Relaxed);
        hear(&deck, 1.5, 44_100);
        eventually("the next song", || lock(&deck.inner).ahead.is_some());
        // Its file does not open yet, and meanwhile someone wants another one.
        let next = set_next(&deck, Some(song("tone")));
        deck.seek(1.);
        shelf.is_slow.store(false, Ordering::Relaxed);
        listen(&deck, 4.5);
        let status = deck.status();
        assert_eq!((status.turn, status.channels), (next, 2));
        assert!((status.seconds - 2.5).abs() < 0.1, "{status:?}");
    }

    #[test]
    fn after_the_end_comes_the_next_song() {
        let deck = deck();
        let first = deck.play(&song("tone"));
        let next = set_next(&deck, Some(song("mono")));
        deck.seek(100.);
        listen(&deck, 0.5);
        assert_eq!(deck.status().turn, next);
        deck.seek(100.);
        eventually("the end", || deck.status().state == State::Stopped);
        let status = deck.status();
        assert!(next > first);
        assert_eq!((status.turn, status.end), (next, Some(End::Finished)));
    }

    #[test]
    fn a_song_that_is_decoded_before_anyone_hears_it_is_not_forgotten() {
        let deck = deck();
        let is_decoded = || lock(&deck.inner).end.is_some();
        let (_, next) = almost_over(&deck, "mono");
        eventually("both songs", is_decoded);
        assert_eq!(set_next(&deck, Some(song("mono"))), next);
        assert!(is_decoded());
        listen(&deck, 0.8);
        assert_eq!(deck.status().turn, next);
        deck.seek(0.2);
        listen(&deck, 0.1);
        let status = deck.status();
        assert_eq!((status.turn, status.end), (next, None));
        assert!((0.25..0.4).contains(&status.seconds), "{}", status.seconds);

        // One that cannot play is not tried again and again, and another one can take its place.
        deck.play(&song("tone"));
        let next = set_next(&deck, Some(song("missing")));
        hear(&deck, 2.5, 44_100);
        eventually("the end", is_decoded);
        assert_eq!(set_next(&deck, Some(song("missing"))), next);
        let next = set_next(&deck, Some(song("mono")));
        listen(&deck, 1.);
        let status = deck.status();
        assert_eq!((status.turn, status.end), (next, None));
    }

    #[test]
    fn a_song_with_another_rate_needs_another_output() {
        let deck = deck();
        deck.play(&song("tone"));
        let next = set_next(&deck, Some(song("mono")));
        let action = || {
            deck.wait_for_change(Wanted::default(), Duration::ZERO)
                .action
        };
        eventually("sound", || action() == Action::Sound(44_100));
        eventually("the second song", || {
            let mut frames = [[0.; 2]; 441];
            fill(&deck, &mut frames, 44_100);
            action() == Action::Sound(48_000)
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
        assert!(heard(&deck).is_empty());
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
        set_next(&deck, Some(song("tone")));
        eventually("the end", || deck.status().state == State::Stopped);
        let status = deck.status();
        assert_eq!(status.turn, turn);
        assert_eq!(status.end, Some(End::Failed("There is no missing".into())));

        // The one before it plays to its end first.
        deck.play(&song("mono"));
        let next = set_next(&deck, Some(song("missing")));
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
        assert_eq!(fill(&deck, &mut [[9.; 2]; 100], 44_100), 0);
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
        let queued = || lock(&deck.inner).queued();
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
            assert!(loudest(&heard(&deck), 0) > 0.4);
        }
        deck.set_volume(1., 0.);
        let loud = Sliders {
            preamp: 12.,
            ..Sliders::default()
        };
        deck.set_equalizer(true, loud);
        let frames = hear(&deck, 0.2, 44_100);
        assert_eq!(loudest(&frames, 0), 1.);
        assert!(loudest(&heard(&deck), 0) > 1.5);
    }

    #[test]
    fn the_music_gets_quieter_before_it_stops() {
        let deck = deck();
        let turn = deck.play(&song("tone"));
        let full = loudest(&hear(&deck, 0.5, 44_100)[8000..], 0);
        deck.fade_out();
        let session = lock(&deck.inner).session;
        for (seconds, part) in [(0.5, 0.75_f32), (0.5, 0.5), (0.5, 0.25), (0.45, 0.025)] {
            let frames = hear(&deck, seconds, 44_100);
            let now = loudest(&frames[frames.len() - 441..], 0) / full;
            assert!((now - part.powi(2)).abs() < 0.02, "{part}: {now}");
            // Asking again does not make it longer.
            deck.fade_out();
        }
        assert_eq!(lock(&deck.inner).session, session);
        // The rest is silent, and nothing comes after it.
        let frames = hear(&deck, 0.2, 44_100);
        assert!(loudest(&frames[2300..], 0) < 0.001);
        let stopped = Status {
            turn,
            ..Status::default()
        };
        assert_eq!(deck.status(), stopped);
        assert_ne!(lock(&deck.inner).session, session);
        // The next song is as loud as always.
        deck.play(&song("tone"));
        assert!((loudest(&hear(&deck, 0.5, 44_100)[8000..], 0) / full - 1.).abs() < 0.03);
    }

    #[test]
    fn a_pause_ends_the_quieter_part() {
        let deck = deck();
        deck.play(&song("tone"));
        let full = loudest(&hear(&deck, 0.5, 44_100)[8000..], 0);
        deck.fade_out();
        hear(&deck, 1., 44_100);
        deck.pause();
        deck.resume();
        let frames = hear(&deck, 0.5, 44_100);
        assert!((loudest(&frames, 0) / full - 1.).abs() < 0.03);
    }

    #[test]
    fn what_nobody_hears_stops_at_once() {
        let shelf = Arc::new(Shelf::default());
        let deck = Deck::new(Arc::clone(&shelf) as Arc<dyn Songs>);
        deck.play(&song("tone"));
        hear(&deck, 0.1, 44_100);
        deck.pause();
        deck.fade_out();
        assert_eq!(deck.status().state, State::Stopped);
        shelf.is_slow.store(true, Ordering::Relaxed);
        deck.play(&song("tone"));
        assert!(deck.status().waits);
        deck.fade_out();
        assert_eq!(deck.status().state, State::Stopped);
        shelf.is_slow.store(false, Ordering::Relaxed);
    }

    #[test]
    fn a_song_that_ends_while_it_gets_quieter_has_no_successor() {
        let deck = deck();
        deck.play(&song("tone"));
        hear(&deck, 2.5, 44_100);
        deck.fade_out();
        hear(&deck, 1., 44_100);
        let status = deck.status();
        assert_eq!((status.state, status.end), (State::Stopped, None));
        assert_eq!(lock(&deck.inner).fade, None);
    }

    #[test]
    fn the_output_knows_what_to_do() {
        let deck = deck();
        let long = Duration::from_secs(20);
        let start = Wanted::default();
        assert_eq!(deck.wait_for_change(start, Duration::ZERO), start);
        deck.play(&song("tone"));
        eventually("a full queue", || lock(&deck.inner).is_full());
        let sound = deck.wait_for_change(start, long);
        assert_eq!(sound.action, Action::Sound(44_100));
        deck.pause();
        let pause = deck.wait_for_change(sound, long);
        assert_eq!(
            (pause.session, pause.action),
            (sound.session, Action::Pause)
        );
        deck.resume();
        assert_eq!(deck.wait_for_change(pause, long), sound);
        // Another place in the song makes what the output has useless.
        deck.seek(1.);
        assert_ne!(deck.wait_for_change(sound, long).session, sound.session);
        // The end does not.
        eventually("sound", || !deck.status().waits);
        let sound = deck.wait_for_change(sound, long);
        hear(&deck, 2.5, 44_100);
        let rest = deck.wait_for_change(sound, long);
        assert_eq!((rest.session, rest.action), (sound.session, Action::Rest));
        deck.fail("Too quiet".into());
        assert_eq!(deck.status().end, Some(End::NoSound("Too quiet".into())));
        let stopped = deck.wait_for_change(rest, long);
        assert_ne!(stopped.session, rest.session);
        assert_eq!(stopped.action, Action::Rest);
        deck.close();
        assert_eq!(deck.wait_for_change(stopped, long).action, Action::End);
    }

    #[test]
    fn someone_who_waits_sees_every_change_at_once() {
        let deck = deck();
        deck.play(&song("tone"));
        eventually("sound", || !deck.status().waits);
        std::thread::scope(|scope| {
            let (sender, receiver) = std::sync::mpsc::channel();
            let watched = &deck;
            scope.spawn(move || {
                let mut known = Wanted::default();
                while known.action != Action::End {
                    known = watched.wait_for_change(known, Duration::from_secs(60));
                    sender.send(known.action).unwrap();
                }
            });
            let next = || receiver.recv_timeout(Duration::from_secs(20));
            assert_eq!(next(), Ok(Action::Sound(44_100)));
            for _ in 0..500 {
                deck.pause();
                assert_eq!(next(), Ok(Action::Pause));
                deck.resume();
                assert_eq!(next(), Ok(Action::Sound(44_100)));
            }
            deck.close();
            // Stopping and closing may be seen as one change.
            assert!(receiver.iter().any(|action| action == Action::End));
        });
    }

    #[test]
    fn the_output_is_woken_when_there_is_sound_again() {
        struct Bell(AtomicBool);
        impl std::task::Wake for Bell {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        let bell = Arc::new(Bell(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&bell));
        let deck = deck();
        let poll = || {
            let context = Context::from_waker(&waker);
            deck.poll(&context, &mut [[0.; 2]; 100], 44_100)
        };
        assert_eq!(poll(), Poll::Pending);
        assert!(!bell.0.load(Ordering::Relaxed));
        deck.play(&song("tone"));
        eventually("sound", || {
            let is_woken = bell.0.swap(false, Ordering::Relaxed);
            is_woken && poll() == Poll::Ready(100)
        });
        deck.pause();
        assert_eq!(poll(), Poll::Pending);
        deck.resume();
        assert!(bell.0.load(Ordering::Relaxed));
    }

    #[test]
    fn the_picture_shows_what_is_heard_now() {
        let mut inner = Inner::default();
        assert!(inner.heard(Instant::now()).is_empty());
        inner.status.rate = 1000;
        let frames: Vec<_> = (0..3000).map(|number| [number as f32; 2]).collect();
        inner.remember(&frames, 1000);
        let then = inner.taken_at.unwrap();
        for (part, waits) in [(0., 1.), (0.2, 0.8), (1., 0.), (4., 0.)] {
            let heard = inner.heard(then + Duration::from_secs_f64(LATENCY * part));
            assert_eq!(heard.len(), spectrum::FRAMES);
            let last = 2999. - LATENCY as f32 * waits * 1000.;
            assert!((heard.last().unwrap()[0] - last).abs() < 2., "{part}");
        }
        inner.remember(&frames[..10], 1000);
        let waiting = (LATENCY * 1000.) as usize;
        assert_eq!(inner.taken.len(), spectrum::FRAMES + waiting);
    }

    #[test]
    fn a_position_is_what_is_heard_now() {
        let deck = deck();
        let then = Instant::now();
        let position = |now| deck.position(now).1;
        assert!(position(then).abs() < 1e-9);
        {
            let mut inner = lock(&deck.inner);
            inner.status.seconds = 5.;
            inner.taken_at = Some(then);
        }
        for (part, lag) in [(0., 1.), (0.25, 0.75), (1., 0.), (9., 0.)] {
            let position = position(then + Duration::from_secs_f64(LATENCY * part));
            assert!((position - (5. - LATENCY * lag)).abs() < 1e-6, "{part}");
        }
        // The start of a song comes out of the speakers later.
        lock(&deck.inner).status.seconds = LATENCY / 2.;
        assert!((position(then) + LATENCY / 2.).abs() < 1e-9);
        // The output has nothing of another place yet.
        let turn = deck.play(&song("tone"));
        hear(&deck, 0.1, 44_100);
        deck.pause();
        deck.seek(1.);
        let (now, seconds) = deck.position(Instant::now());
        assert!(now == turn && (seconds - 1.).abs() < 1e-9);
    }

    #[test]
    fn a_song_that_ran_dry_waits_for_enough() {
        let mut inner = Inner::default();
        inner.status.state = State::Playing;
        let block = |count| Block {
            seconds: 0.,
            frames: vec![[0.5; 2]; count],
            rate: 1000,
            channels: 2,
            bytes: 1,
        };
        inner.queue.push_back(Queued {
            turn: 1,
            block: block(100),
        });
        let mut frames = [[0.; 2]; 80];
        assert_eq!(inner.take(&mut frames, 1000), 80);
        assert_eq!((inner.queued(), inner.status.waits), (20, false));
        assert_eq!(inner.take(&mut frames, 1000), 20);
        assert!(inner.status.waits);

        let deck = deck();
        *lock(&deck.inner) = inner;
        let waits = || lock(&deck.inner).status.waits;
        for (count, still_waits) in [(400, true), (99, true), (1, false)] {
            assert!(deck.queue(0, 1, block(count)));
            assert_eq!(waits(), still_waits, "{count}");
        }
        assert!(!deck.queue(1, 1, block(1)));
    }
}
