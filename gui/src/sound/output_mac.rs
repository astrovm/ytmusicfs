//! Sends the sound of a [`Deck`] to Core Audio. It plays on whatever the person has chosen in the
//! settings of the Mac, also when that changes.

use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use coreaudio::Error;
use coreaudio::audio_unit::audio_format::LinearPcmFlags;
use coreaudio::audio_unit::render_callback::{Args, data::Interleaved};
use coreaudio::audio_unit::{AudioUnit, Element, IOType, SampleFormat, Scope, StreamFormat};

use super::Frame;
use super::deck::{Action, Deck, Wanted};

/// How long Core Audio needs for what it has, in seconds.
pub const LATENCY: f64 = 0.03;

/// How long a song may have nothing after it before the output stops.
const CHECK: Duration = Duration::from_secs(1);

/// Plays what the deck has, until the deck is closed.
pub fn play(deck: &Arc<Deck>) {
    play_to(deck, |rate| Output::new(deck, rate));
}

fn play_to(deck: &Deck, open: impl Fn(u32) -> Result<Output, Error>) {
    let mut output: Option<Output> = None;
    let mut known = Wanted::default();
    loop {
        let wanted = deck.wait_for_change(known, CHECK);
        let result = match wanted.action {
            Action::End => return,
            Action::Sound(rate) => sound(&mut output, &open, rate),
            // The end of the last song needs a moment.
            Action::Rest if wanted != known => Ok(()),
            // Core Audio only has what is heard at once. The rest is still in the deck.
            Action::Pause | Action::Rest => {
                if let Some(output) = &mut output {
                    // It has nothing more to play, and the next song starts it again.
                    let _failed = output.unit.stop();
                }
                Ok(())
            }
        };
        known = wanted;
        if let Err(error) = result {
            // The next song tries again.
            output = None;
            deck.fail(format!("There is no sound output: {error}"));
        }
    }
}

fn sound(
    output: &mut Option<Output>,
    open: impl Fn(u32) -> Result<Output, Error>,
    rate: u32,
) -> Result<(), Error> {
    let same = output.take_if(|output| output.rate != rate);
    if same.is_some() {
        // The song before this one ends first.
        std::thread::sleep(Duration::from_secs_f64(LATENCY));
    }
    drop(same);
    let output = match output {
        Some(output) => output,
        None => output.insert(open(rate)?),
    };
    // Again does no harm.
    output.unit.start()
}

/// A connection to Core Audio that plays at one rate.
struct Output {
    unit: AudioUnit,
    rate: u32,
}

impl Output {
    fn new(deck: &Arc<Deck>, rate: u32) -> Result<Self, Error> {
        let mut unit = AudioUnit::new_uninitialized(IOType::DefaultOutput)?;
        let format = StreamFormat {
            sample_rate: rate.into(),
            sample_format: SampleFormat::F32,
            flags: LinearPcmFlags::IS_FLOAT | LinearPcmFlags::IS_PACKED,
            channels: 2,
        };
        unit.set_stream_format(format, Scope::Input, Element::Output)?;
        let deck = Arc::clone(deck);
        unit.set_render_callback(move |args: Args<Interleaved<f32>>| {
            fill(&deck, args.data.buffer, rate);
            Ok(())
        })?;
        unit.initialize()?;
        Ok(Self { unit, rate })
    }
}

/// Takes what the deck has. The rest is silent.
fn fill(deck: &Deck, samples: &mut [f32], rate: u32) {
    let (frames, _) = samples.as_chunks_mut();
    // Core Audio asks again by itself.
    let context = Context::from_waker(Waker::noop());
    let mut done = 0;
    while let Poll::Ready(count) = deck.poll(&context, &mut frames[done..], rate) {
        done += count;
    }
    frames[done..].fill(Frame::default());
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::sound::deck::tests::{Shelf, set_next, song};
    use crate::sound::deck::{End, State};
    use fake_youtube::eventually;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread::JoinHandle;
    use std::time::Instant;

    /// A deck that plays to the real output, where nobody hears it.
    struct Room {
        deck: Arc<Deck>,
        output: Option<JoinHandle<()>>,
    }

    impl Room {
        fn new() -> Self {
            let deck = Deck::new(Arc::new(Shelf::default()));
            deck.set_volume(0., 0.);
            let player = Arc::clone(&deck);
            let output = Some(std::thread::spawn(move || play(&player)));
            Self { deck, output }
        }

        fn wait_for(&self, seconds: f64) {
            eventually("the song", || self.deck.status().seconds >= seconds);
        }

        fn wait_for_the_end(&self) {
            eventually("the end", || self.deck.status().state == State::Stopped);
        }
    }

    impl Drop for Room {
        fn drop(&mut self) {
            self.deck.close();
            assert!(self.output.take().unwrap().join().is_ok());
        }
    }

    #[test]
    fn songs_take_as_long_as_they_are() {
        let room = Room::new();
        room.deck.play(&song("tone"));
        set_next(&room.deck, Some(song("mono")));
        room.wait_for(0.1);
        let start = Instant::now();
        room.wait_for(1.);
        let second = start.elapsed().as_secs_f64();
        assert!((0.8..1.1).contains(&second), "{second}");
        // The next one has another rate, and one second.
        let first = room.deck.status().turn;
        eventually("the next song", || room.deck.status().turn != first);
        room.wait_for(0.1);
        let next = Instant::now();
        room.wait_for_the_end();
        assert_eq!(room.deck.status().end, Some(End::Finished));
        let second = next.elapsed().as_secs_f64();
        assert!((0.8..1.1).contains(&second), "{second}");
        // Between them, the output opens again. How long that takes depends on the Mac, but nobody
        // waits for the next look at the deck.
        let length = start.elapsed().as_secs_f64();
        let longest = 3.9 + CHECK.as_secs_f64();
        assert!((3.7..longest).contains(&length), "{length}");
    }

    #[test]
    fn a_pause_loses_nothing() {
        let room = Room::new();
        room.deck.play(&song("tone"));
        room.wait_for(1.);
        room.deck.pause();
        std::thread::sleep(Duration::from_millis(100));
        let place = room.deck.status().seconds;
        std::thread::sleep(CHECK);
        assert!((room.deck.status().seconds - place).abs() < f64::EPSILON);
        let start = Instant::now();
        room.deck.resume();
        room.wait_for_the_end();
        let rest = start.elapsed().as_secs_f64();
        assert!((place + rest - 3.02).abs() < 0.2, "{place} {rest}");
        // Stopped after a while, it still starts again.
        std::thread::sleep(CHECK * 3);
        room.deck.play(&song("tone"));
        room.wait_for(0.5);
    }

    #[test]
    fn the_output_stops_a_moment_after_the_last_song() {
        let deck = Deck::new(Arc::new(Shelf::default()));
        deck.set_volume(0., 0.);
        let (player, last) = (Arc::clone(&deck), Arc::new(Mutex::new(Instant::now())));
        let asked = Arc::clone(&last);
        let output = std::thread::spawn(move || {
            play_to(&player, |rate| {
                let mut output = Output::new(&player, rate)?;
                let (deck, asked) = (Arc::clone(&player), Arc::clone(&asked));
                let listen = move |args: Args<Interleaved<f32>>| {
                    *asked.lock().unwrap() = Instant::now();
                    fill(&deck, args.data.buffer, rate);
                    Ok(())
                };
                output.unit.set_render_callback(listen)?;
                Ok(output)
            });
        });
        deck.play(&song("mono"));
        eventually("the end", || deck.status().state == State::Stopped);
        let end = Instant::now();
        eventually("silence", || last.lock().unwrap().elapsed() > CHECK);
        let moment = last.lock().unwrap().duration_since(end);
        assert!(moment > CHECK / 2 && moment < CHECK * 2, "{moment:?}");
        deck.close();
        output.join().unwrap();
    }

    #[test]
    fn an_output_that_is_not_there_is_reported() {
        let deck = Deck::new(Arc::new(Shelf::default()));
        deck.set_volume(0., 0.);
        let is_missing = Arc::new(AtomicBool::new(true));
        let (player, missing) = (Arc::clone(&deck), Arc::clone(&is_missing));
        let output = std::thread::spawn(move || {
            play_to(&player, |rate| {
                if missing.load(Ordering::Relaxed) {
                    return Err(Error::NoMatchingDefaultAudioUnitFound);
                }
                Output::new(&player, rate)
            });
        });
        deck.play(&song("tone"));
        eventually("an error", || deck.status().end.is_some());
        let end = deck.status().end;
        let Some(End::NoSound(reason)) = end else {
            panic!("{end:?}");
        };
        assert!(reason.starts_with("There is no sound output: "), "{reason}");
        // The next song tries again.
        is_missing.store(false, Ordering::Relaxed);
        deck.play(&song("tone"));
        eventually("the song", || deck.status().seconds >= 0.2);
        deck.close();
        output.join().unwrap();
    }

    #[test]
    fn what_the_deck_does_not_have_is_silent() {
        let deck = Deck::new(Arc::new(Shelf::default()));
        let mut samples = [1.; 7];
        fill(&deck, &mut samples[..6], 44_100);
        assert_eq!(samples, [0., 0., 0., 0., 0., 0., 1.]);
        deck.play(&song("tone"));
        let mut samples = vec![0.; 2 * 4410];
        eventually("the song", || {
            fill(&deck, &mut samples, 44_100);
            samples.iter().any(|sample| sample.abs() > 0.1)
        });
    }
}
