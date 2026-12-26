//! Sends the sound of a [`Deck`] to PulseAudio, or to PipeWire, which speaks the same protocol.

use std::ffi::CString;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::executor::block_on;
use pulseaudio::protocol::stream::{BufferAttr, StreamFlags};
use pulseaudio::protocol::{self, ChannelMap, Prop, SampleFormat, SampleSpec};
use pulseaudio::{Client, ClientError, PlaybackSource, PlaybackStream};

use super::Frame;
use super::deck::{Action, Deck, Wanted};

/// How long the sound server needs for what it has, in seconds.
pub const LATENCY: f64 = 0.25;

/// How often to look whether the server is still there. What it has is heard long before.
const CHECK: Duration = Duration::from_secs(1);
const FRAME_BYTES: usize = size_of::<Frame>();
/// Servers let programs of the same person in without the right cookie, but not without one of
/// this size. Inside Flatpak there is none to read.
const COOKIE_BYTES: usize = 256;

/// Plays what the deck has, until the deck is closed.
pub fn play(deck: &Arc<Deck>) {
    play_to(deck, || {
        let socket = pulseaudio::socket_path_from_env().ok_or(ClientError::ServerUnavailable)?;
        connect(&socket, pulseaudio::cookie_path_from_env().as_deref())
    });
}

fn connect(socket: &Path, cookie: Option<&Path>) -> Result<Client, ClientError> {
    let mut cookie = cookie
        .and_then(|cookie| std::fs::read(cookie).ok())
        .unwrap_or_default();
    cookie.resize(COOKIE_BYTES, 0);
    Client::new_unix(c"YTMusicFS", UnixStream::connect(socket)?, Some(cookie))
}

fn play_to(deck: &Arc<Deck>, connect: impl Fn() -> Result<Client, ClientError>) {
    let mut output: Option<Output> = None;
    let mut known = Wanted::default();
    loop {
        let wanted = deck.wait_for_change(known, CHECK);
        let result = match wanted.action {
            Action::End => return,
            Action::Sound(rate) => sound(&mut output, deck, &connect, rate, wanted.session),
            // Keeps the rest for later.
            Action::Pause => silence(&mut output, wanted.session, true),
            // Keeps the end of the last song until someone has heard it.
            Action::Rest => silence(&mut output, wanted.session, wanted == known),
        };
        known = wanted;
        if let Err(error) = result {
            // The next song gets a new connection.
            output = None;
            if let Action::Sound(_) = wanted.action {
                deck.fail(explain(&error));
            }
        }
    }
}

fn sound(
    output: &mut Option<Output>,
    deck: &Arc<Deck>,
    connect: impl Fn() -> Result<Client, ClientError>,
    rate: u32,
    session: u64,
) -> Result<(), ClientError> {
    if let Some(output) = output {
        output.follow(session)?;
        output.cork(false)?;
        if output.rate == rate {
            return Ok(());
        }
        // The song before this one ends first.
        block_on(output.stream.drain())?;
    }
    *output = None;
    *output = Some(Output::new(deck, &connect()?, rate, session)?);
    Ok(())
}

fn silence(output: &mut Option<Output>, session: u64, is_corked: bool) -> Result<(), ClientError> {
    match output {
        Some(output) => {
            let is_new = output.follow(session)?;
            output.cork(is_corked || is_new)
        }
        None => Ok(()),
    }
}

fn explain(error: &ClientError) -> String {
    match error {
        ClientError::ServerUnavailable | ClientError::Io(_) => {
            "There is no sound server (PipeWire or PulseAudio)".to_owned()
        }
        _ => format!("The sound server stopped: {error}"),
    }
}

/// How the desktop shows the stream.
fn properties() -> protocol::Props {
    let mut props = protocol::Props::new();
    let app = CString::from(c"io.github.astrovm.YTMusicFS");
    props.set(Prop::ApplicationId, app.clone());
    props.set(Prop::ApplicationIconName, app);
    props.set(Prop::MediaRole, c"music");
    props.set(Prop::MediaName, c"YouTube Music");
    props
}

/// A stream of the sound server that plays at one rate.
struct Output {
    stream: PlaybackStream,
    rate: u32,
    session: u64,
}

impl Output {
    fn new(
        deck: &Arc<Deck>,
        client: &Client,
        rate: u32,
        session: u64,
    ) -> Result<Self, ClientError> {
        let size = (f64::from(rate) * LATENCY) as u32 * FRAME_BYTES as u32;
        let parameters = protocol::PlaybackStreamParams {
            sample_spec: SampleSpec {
                format: SampleFormat::Float32Le,
                channels: 2,
                sample_rate: rate,
            },
            channel_map: ChannelMap::stereo(),
            buffer_attr: BufferAttr {
                target_length: size,
                // The deck has more than this when it starts.
                pre_buffering: size / 2,
                ..BufferAttr::default()
            },
            flags: StreamFlags {
                // The size above includes what the sound card needs.
                adjust_latency: true,
                ..StreamFlags::default()
            },
            props: properties(),
            ..Default::default()
        };
        let source = Source {
            deck: Arc::clone(deck),
            rate,
            frames: Vec::new(),
        };
        Ok(Self {
            stream: block_on(client.create_playback_stream(parameters, source))?,
            rate,
            session,
        })
    }

    /// Forgets the sound of an earlier session. Returns whether it was one.
    fn follow(&mut self, session: u64) -> Result<bool, ClientError> {
        let is_new = self.session != session;
        if is_new {
            block_on(self.stream.flush())?;
            self.session = session;
        }
        Ok(is_new)
    }

    /// Pauses the stream or goes on. Again does no harm, and finds out whether it still exists.
    fn cork(&self, is_corked: bool) -> Result<(), ClientError> {
        if is_corked {
            block_on(self.stream.cork())
        } else {
            block_on(self.stream.uncork())
        }
    }
}

/// Gives the server what the deck has, and nothing while the deck has nothing.
struct Source {
    deck: Arc<Deck>,
    rate: u32,
    frames: Vec<Frame>,
}

impl PlaybackSource for Source {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &mut [u8],
    ) -> Poll<usize> {
        let source = &mut *self;
        let frames = &mut source.frames;
        frames.resize(bytes.len() / FRAME_BYTES, Frame::default());
        let count = source.deck.poll(context, frames, source.rate);
        count.map(|count| write(&frames[..count], bytes))
    }
}

/// Writes frames the way the server wants them. Returns how many bytes that took.
fn write(frames: &[Frame], bytes: &mut [u8]) -> usize {
    let samples = frames.iter().flatten();
    let (places, _) = bytes.as_chunks_mut();
    for (sample, place) in samples.zip(places) {
        *place = sample.to_le_bytes();
    }
    frames.len() * FRAME_BYTES
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::sound::deck::tests::{Shelf, set_next, song};
    use crate::sound::deck::{End, State};
    use fake_youtube::eventually;
    use fake_youtube::sound::SoundServer;
    use std::thread::JoinHandle;

    /// A deck that plays to a server where nobody hears it.
    struct Room {
        server: SoundServer,
        deck: Arc<Deck>,
        output: Option<JoinHandle<()>>,
    }

    fn room() -> Room {
        let server = SoundServer::new();
        let deck = Deck::new(Arc::new(Shelf::default()));
        let (player, socket) = (Arc::clone(&deck), server.socket());
        let output = std::thread::spawn(move || {
            play_to(&player, || connect(&socket, None));
        });
        Room {
            server,
            deck,
            output: Some(output),
        }
    }

    impl Room {
        fn wait_for(&self, seconds: f64) {
            eventually("the song", || self.deck.status().seconds >= seconds);
        }

        fn wait_for_the_end(&self) {
            eventually("the end", || self.deck.status().state == State::Stopped);
            // What the server still has.
            std::thread::sleep(Duration::from_millis(500));
        }

        /// How long the only part with sound is.
        fn length(&self) -> f64 {
            let parts = self.server.parts();
            assert_eq!(parts.len(), 1, "{parts:?}");
            parts[0].1
        }
    }

    impl Drop for Room {
        fn drop(&mut self) {
            self.deck.close();
            let output = self.output.take().unwrap();
            assert!(output.join().is_ok());
        }
    }

    #[test]
    fn songs_are_heard_from_start_to_end_without_holes() {
        let room = room();
        room.deck.play(&song("tone"));
        set_next(&room.deck, Some(song("tone")));
        room.wait_for(1.);
        room.wait_for_the_end();
        assert_eq!(room.deck.status().end, Some(End::Finished));
        // Each song has 3.02 seconds. A hole would make this longer.
        let length = room.length();
        assert!((6.02..6.1).contains(&length), "{length}");
    }

    #[test]
    fn the_desktop_knows_who_plays() {
        let room = room();
        room.deck.play(&song("tone"));
        room.wait_for(0.1);
        let stream = room.server.stream();
        for property in [
            "application.id = \"io.github.astrovm.YTMusicFS\"",
            "application.icon_name = \"io.github.astrovm.YTMusicFS\"",
            "media.role = \"music\"",
            "media.name = \"YouTube Music\"",
        ] {
            assert!(stream.contains(property), "{property}: {stream}");
        }
    }

    #[test]
    fn a_pause_loses_nothing() {
        let room = room();
        room.deck.play(&song("tone"));
        room.wait_for(1.);
        room.deck.pause();
        std::thread::sleep(Duration::from_millis(1500));
        room.deck.resume();
        room.wait_for_the_end();
        let parts = room.server.parts();
        assert_eq!(parts.len(), 2, "{parts:?}");
        let (first, second) = (parts[0], parts[1]);
        assert!((0.7..1.6).contains(&first.1), "{parts:?}");
        assert!((2.9..3.15).contains(&(first.1 + second.1)), "{parts:?}");
        let pause = second.0 - first.0 - first.1;
        assert!((1.2..1.9).contains(&pause), "{parts:?}");
    }

    #[test]
    fn a_stop_is_heard_at_once_and_a_new_song_starts_clean() {
        let room = room();
        room.deck.play(&song("tone"));
        room.wait_for(1.);
        room.deck.stop();
        std::thread::sleep(Duration::from_millis(1200));
        let length = room.length();
        assert!((0.7..1.3).contains(&length), "{length}");
        // Paused, moved and played again: only the new place is heard.
        room.deck.play(&song("tone"));
        room.wait_for(0.6);
        room.deck.pause();
        std::thread::sleep(Duration::from_millis(300));
        room.deck.seek(2.);
        std::thread::sleep(Duration::from_millis(300));
        room.deck.resume();
        room.wait_for_the_end();
        let parts = room.server.parts();
        assert_eq!(parts.len(), 3, "{parts:?}");
        assert!((0.9..1.15).contains(&parts[2].1), "{parts:?}");
    }

    #[test]
    fn a_song_with_another_rate_waits_for_the_end_of_the_last_one() {
        let room = room();
        room.deck.play(&song("tone"));
        set_next(&room.deck, Some(song("mono")));
        room.wait_for(1.);
        room.wait_for_the_end();
        let parts = room.server.parts();
        let length: f64 = parts.iter().map(|part| part.1).sum();
        assert!((3.9..4.2).contains(&length), "{parts:?}");
    }

    #[test]
    fn a_server_that_ends_is_reported_and_the_next_song_looks_for_a_new_one() {
        let mut room = room();
        room.deck.play(&song("tone"));
        room.wait_for(0.5);
        room.server.stop();
        let end = || room.deck.status().end;
        eventually("an error", || end().is_some());
        let expected = "There is no sound server (PipeWire or PulseAudio)".to_owned();
        room.deck.play(&song("tone"));
        eventually("an error", || end() == Some(End::NoSound(expected.clone())));
    }

    #[test]
    fn a_server_that_ends_during_a_pause_is_missed_later() {
        let mut room = room();
        room.deck.play(&song("tone"));
        room.wait_for(0.5);
        room.deck.pause();
        room.server.stop();
        std::thread::sleep(CHECK * 2);
        let status = room.deck.status();
        assert_eq!((status.state, status.end), (State::Paused, None));
        room.deck.resume();
        eventually("an error", || room.deck.status().end.is_some());
        let expected = "There is no sound server (PipeWire or PulseAudio)".to_owned();
        assert_eq!(room.deck.status().end, Some(End::NoSound(expected)));
    }

    #[test]
    fn nothing_plays_until_a_new_place_has_sound() {
        let server = SoundServer::new();
        let deck = Deck::new(Arc::new(Shelf::default()));
        let client = connect(&server.socket(), None).unwrap();
        let mut output = Some(Output::new(&deck, &client, 44_100, 1).unwrap());
        for (session, is_corked, is_paused) in [
            (1, false, false),
            (1, true, true),
            (1, false, false),
            (2, false, true),
            (2, false, false),
        ] {
            silence(&mut output, session, is_corked).unwrap();
            assert_eq!(server.is_paused(), is_paused, "{session}");
        }
    }

    #[test]
    fn a_cookie_of_any_size_opens_the_server() {
        let server = SoundServer::new();
        let folder = tempfile::tempdir().unwrap();
        let cookie = folder.path().join("cookie");
        assert!(connect(&server.socket(), Some(&cookie)).is_ok());
        for size in [1, COOKIE_BYTES, 2 * COOKIE_BYTES] {
            std::fs::write(&cookie, vec![7; size]).unwrap();
            assert!(connect(&server.socket(), Some(&cookie)).is_ok(), "{size}");
        }
    }

    #[test]
    fn every_error_is_explained() {
        let none = "There is no sound server (PipeWire or PulseAudio)";
        assert_eq!(explain(&ClientError::ServerUnavailable), none);
        let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        assert_eq!(explain(&ClientError::Io(refused)), none);
        let words = explain(&ClientError::Disconnected);
        assert!(words.starts_with("The sound server stopped: "), "{words}");
    }
}
