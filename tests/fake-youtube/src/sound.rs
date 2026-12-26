//! A sound server with an output that nobody hears. It records what programs play.

use std::io::Read;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};

use tempfile::TempDir;

use crate::{eventually, lock};

/// How many samples for each ear it records in a second.
pub const RATE: usize = 44_100;

pub struct SoundServer {
    folder: TempDir,
    server: Child,
    recorder: Child,
    /// The samples of the left ear.
    heard: Arc<Mutex<Vec<i16>>>,
}

impl Default for SoundServer {
    fn default() -> Self {
        Self::new()
    }
}

impl SoundServer {
    /// Starts a server and waits until it records.
    #[must_use]
    pub fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let program = |name: &str| {
            let mut command = Command::new(name);
            command
                .env("HOME", folder.path())
                .env("XDG_RUNTIME_DIR", folder.path())
                .env_remove("PULSE_SERVER")
                .stderr(Stdio::null());
            command
        };
        std::fs::create_dir(folder.path().join("pulse")).unwrap();
        let socket = folder.path().join("pulse/native");
        let protocol = format!(
            "module-native-protocol-unix auth-anonymous=1 socket={}",
            socket.display()
        );
        let server = program("pulseaudio")
            .args(["-n", "--daemonize=no", "--exit-idle-time=-1"])
            .args(["--use-pid-file=no", "--disable-shm=yes"])
            .args(["-L", "module-null-sink sink_name=nobody rate=44100"])
            .args(["-L", &protocol])
            .spawn()
            .expect("PulseAudio is needed for this test");
        eventually("a sound server", || socket.exists());
        let mut recorder = program("parec")
            .args(["--device=nobody.monitor", "--format=s16le", "--raw"])
            .args(["--rate=44100", "--channels=2", "--latency-msec=20"])
            .stdout(Stdio::piped())
            .spawn()
            .expect("parec is needed for this test");
        let mut sound = recorder.stdout.take().unwrap();
        let heard = Arc::new(Mutex::new(Vec::new()));
        let samples = Arc::clone(&heard);
        std::thread::spawn(move || {
            let mut frame = [0; 4];
            while sound.read_exact(&mut frame).is_ok() {
                lock(&samples).push(i16::from_le_bytes([frame[0], frame[1]]));
            }
        });
        let server = Self {
            folder,
            server,
            recorder,
            heard,
        };
        eventually("a recording", || !server.heard().is_empty());
        server
    }

    /// Where programs find it.
    #[must_use]
    pub fn socket(&self) -> PathBuf {
        self.folder.path().join("pulse/native")
    }

    /// Everything until now, from -32768 to 32767.
    #[must_use]
    pub fn heard(&self) -> Vec<i16> {
        lock(&self.heard).clone()
    }

    /// The parts with sound: where each starts and how long it is, in seconds.
    #[must_use]
    pub fn parts(&self) -> Vec<(f64, f64)> {
        let mut parts: Vec<(usize, usize)> = Vec::new();
        for (place, sample) in self.heard().into_iter().enumerate() {
            if sample.unsigned_abs() < 100 {
                continue;
            }
            match parts.last_mut() {
                // Every wave passes through zero, and files end with a bit of silence.
                Some((_, end)) if place - *end < RATE / 25 => *end = place,
                _ => parts.push((place, place)),
            }
        }
        let seconds = |samples: usize| samples as f64 / RATE as f64;
        let parts = parts.into_iter();
        parts
            .map(|(start, end)| (seconds(start), seconds(end - start)))
            .collect()
    }

    /// Whether the only program that plays something has paused.
    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.stream().contains("Corked: yes")
    }

    /// What the server knows about the only program that plays something.
    #[must_use]
    pub fn stream(&self) -> String {
        let mut command = Command::new("pactl");
        command
            .env("HOME", self.folder.path())
            .env("XDG_RUNTIME_DIR", self.folder.path())
            .env("LC_ALL", "C")
            .env_remove("PULSE_SERVER")
            .args(["list", "sink-inputs"]);
        let output = command.output().expect("pactl is needed for this test");
        let text = String::from_utf8_lossy(&output.stdout).into_owned();
        assert_eq!(text.matches("Corked: ").count(), 1, "{text}");
        text
    }

    /// Ends the server while programs still use it.
    pub fn stop(&mut self) {
        for program in [&mut self.server, &mut self.recorder] {
            // Fails when it has ended before.
            let _ended = program.kill();
            let _status = program.wait();
        }
    }
}

impl Drop for SoundServer {
    fn drop(&mut self) {
        self.stop();
    }
}
