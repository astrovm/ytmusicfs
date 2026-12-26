//! Sends the sound of a [`Deck`] to PulseAudio, or to PipeWire, which speaks the same protocol.

use std::ffi::CString;
use std::sync::Arc;
use std::time::Duration;

use futures::executor::block_on;
use pulseaudio::protocol::stream::BufferAttr;
use pulseaudio::protocol::{self, ChannelMap, Prop, SampleFormat, SampleSpec};
use pulseaudio::{AsPlaybackSource, Client, ClientError, PlaybackStream};

use super::Frame;
use super::deck::{Deck, Wanted};

/// How long the server needs for what it has. Changes can only be heard after that.
const LATENCY: f64 = 0.12;
/// How often to look whether the server is still there.
const CHECK: Duration = Duration::from_secs(1);
const FRAME_BYTES: usize = size_of::<Frame>();

/// A connection to the sound server that plays at one rate.
struct Output {
    stream: PlaybackStream,
    rate: u32,
    corked: bool,
}

/// Plays what the deck has, until the deck is closed.
pub fn play(deck: &Arc<Deck>) {
    let mut output: Option<Output> = None;
    let mut known = Wanted::Silence;
    loop {
        let wanted = deck.wait_for_change(known, CHECK);
        let result = match wanted {
            Wanted::Nothing => return,
            Wanted::Silence => output.as_mut().map_or(Ok(()), |output| output.cork(true)),
            Wanted::Sound(rate) => sound(&mut output, deck, rate),
        };
        known = wanted;
        if let Err(error) = result {
            // The next song gets a new connection.
            output = None;
            if wanted != Wanted::Silence {
                deck.fail(explain(&error));
            }
        }
    }
}

fn sound(output: &mut Option<Output>, deck: &Arc<Deck>, rate: u32) -> Result<(), ClientError> {
    match output {
        Some(output) if output.rate == rate => output.cork(false),
        _ => {
            // The old one goes first, so that both are never heard together.
            *output = None;
            *output = Some(Output::new(deck, rate)?);
            Ok(())
        }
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

impl Output {
    fn new(deck: &Arc<Deck>, rate: u32) -> Result<Self, ClientError> {
        let client = Client::from_env(c"YTMusicFS")?;
        let parameters = protocol::PlaybackStreamParams {
            sample_spec: SampleSpec {
                format: SampleFormat::Float32Le,
                channels: 2,
                sample_rate: rate,
            },
            channel_map: ChannelMap::stereo(),
            buffer_attr: BufferAttr {
                target_length: (f64::from(rate) * LATENCY) as u32 * FRAME_BYTES as u32,
                ..BufferAttr::default()
            },
            props: properties(),
            ..Default::default()
        };
        let deck = Arc::clone(deck);
        let mut frames = Vec::new();
        let source = move |bytes: &mut [u8]| {
            frames.resize(bytes.len() / FRAME_BYTES, Frame::default());
            deck.fill(&mut frames, rate);
            write(&frames, bytes)
        };
        let stream = client.create_playback_stream(parameters, source.as_playback_source());
        Ok(Self {
            stream: block_on(stream)?,
            rate,
            corked: false,
        })
    }

    /// Pauses the stream or goes on, and finds out whether it still exists.
    fn cork(&mut self, corked: bool) -> Result<(), ClientError> {
        let stream = &self.stream;
        if self.corked == corked {
            return block_on(stream.timing_info()).map(|_| ());
        }
        self.corked = corked;
        if corked {
            block_on(stream.cork())?;
            // It would be heard when the stream goes on.
            block_on(stream.flush())
        } else {
            block_on(stream.uncork())
        }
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
