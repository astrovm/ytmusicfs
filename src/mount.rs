//! Serving the library at a mount point until someone unmounts it or stops the program.

use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fuser::{BackgroundSession, Config, MountOption, Session, SessionUnmounter};
use log::info;
use nix::unistd::{dup2_stderr, dup2_stdin, dup2_stdout, setsid};
use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
use signal_hook::iterator::{Handle, Signals};

use crate::fs::Core;
use crate::fuse::Fuse;
use crate::system::Platform;
use crate::util::lock;

/// The kernel keeps a mount alive for files that are still open. After a signal, their users
/// get this long to close them.
const GRACE: Duration = Duration::from_secs(2);
/// How long to wait for a folder that is busy.
const BUSY_TIME: Duration = Duration::from_secs(5);

struct Mount {
    unmounter: SessionUnmounter,
    /// Ends [`SignalWatch::serve`].
    ended: Sender<io::Result<()>>,
}

/// Unmounts when the program is asked to end. Before there is a mount, it cleans up and exits.
pub struct SignalWatch {
    signals: Handle,
    mount: Arc<Mutex<Option<Mount>>>,
}

impl SignalWatch {
    pub fn start(core: &Arc<Core>) -> io::Result<Self> {
        // Ignored signals stay ignored: `nohup` and similar programs ask to go on after them.
        let wanted = [SIGHUP, SIGINT, SIGTERM].into_iter();
        let mut signals = Signals::new(wanted.filter(|signal| !is_ignored(*signal)))?;
        let watch = Self {
            signals: signals.handle(),
            mount: Arc::default(),
        };
        let core = Arc::clone(core);
        let mount = Arc::clone(&watch.mount);
        std::thread::Builder::new()
            .name("signals".into())
            .spawn(move || {
                for signal in signals.forever() {
                    info!("Received signal {signal}");
                    let mut current = lock(&mount);
                    let Some(mut mount) = current.take() else {
                        // Still locked, so that dropping the watch waits for this.
                        core.stop();
                        std::process::exit(128 + signal);
                    };
                    drop(current);
                    let result = mount.unmounter.unmount().or_else(allow_busy);
                    std::thread::sleep(GRACE);
                    // Usually the program has ended by now.
                    let _sent = mount.ended.send(result);
                }
            })?;
        Ok(watch)
    }

    fn mount(
        &self,
        core: &Arc<Core>,
        mount_point: &Path,
        ended: &Sender<io::Result<()>>,
    ) -> io::Result<BackgroundSession> {
        // A signal that arrives now waits until there is something to unmount.
        let mut mount = lock(&self.mount);
        let filesystem = Fuse::new(Arc::clone(core), Platform::HERE);
        let mut session = Session::new(filesystem, mount_point, &config())?;
        *mount = Some(Mount {
            unmounter: session.unmount_callable(),
            ended: ended.clone(),
        });
        drop(mount);
        // A Mac needs answers from the session before the folder is there. This waits for it.
        session.spawn()
    }

    /// Mounts, calls `ready`, and serves requests until the mount ends.
    pub fn serve(
        &self,
        core: &Arc<Core>,
        mount_point: &Path,
        ready: impl FnOnce(),
    ) -> io::Result<()> {
        let (ended, end) = mpsc::channel();
        let session = when_free(BUSY_TIME, || self.mount(core, mount_point, &ended))?;
        std::thread::Builder::new()
            .name("fuse".into())
            .spawn(move || {
                // Fails when nobody waits for the end anymore.
                let _sent = ended.send(session.join());
            })?;
        ready();
        end.recv().unwrap_or(Ok(()))
    }
}

impl Drop for SignalWatch {
    /// After a signal, the program ends with the code of the signal. What its end broke must
    /// not end the program first.
    fn drop(&mut self) {
        self.signals.close();
        let _ended = lock(&self.mount);
    }
}

/// The size of a track can change when it opens, and it must be right at once. Finder asks about
/// each folder again for every song in it, so a Mac remembers folders and missing names for some
/// seconds.
#[cfg(target_os = "macos")]
const MAC_OPTIONS: [&str; 7] = [
    "acregmin=0",
    "acregmax=0",
    "acdirmin=5",
    "acdirmax=5",
    "acrootdirmin=5",
    "acrootdirmax=5",
    "negnamecache",
];

/// How this system mounts the library.
pub fn config() -> Config {
    let mut config = Config::default();
    config.mount_options = vec![MountOption::FSName("ytmusicfs".into()), MountOption::RO];
    #[cfg(target_os = "macos")]
    {
        // The mount would stay for minutes, and everything that looks at it would wait.
        config.mount_options.push(MountOption::AutoUnmount);
        let options = MAC_OPTIONS.map(|option| MountOption::CUSTOM(option.into()));
        config.mount_options.extend(options);
    }
    config
}

/// Mounts, and tries again for a while as long as the folder is busy. On a Mac it can be, right
/// after the last mount there has ended.
fn when_free<T>(patience: Duration, mut mount: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    let start = Instant::now();
    loop {
        match mount() {
            // `mount_nfs` ends with the number of the error.
            Err(error)
                if error.to_string().contains("(exit status: 16)")
                    && start.elapsed() < patience =>
            {
                std::thread::sleep(Duration::from_millis(100));
            }
            result => return result,
        }
    }
}

/// A Mac keeps a mount that someone uses, and unmounts it by force when this program ends.
fn allow_busy(error: io::Error) -> io::Result<()> {
    match error.kind() {
        io::ErrorKind::ResourceBusy => Ok(()),
        _ => Err(error),
    }
}

/// Whether this program was started to ignore a signal. So is what it starts, which can try it.
fn is_ignored(signal: i32) -> bool {
    let mut shell = Command::new("/bin/sh");
    shell.args(["-c", &format!("kill -{signal} $$")]);
    let shell = shell.stdin(Stdio::null()).stderr(Stdio::null());
    shell.status().is_ok_and(|status| status.success())
}

/// Lets go of the terminal, for a mount that continues in the background.
pub fn leave_terminal() -> io::Result<()> {
    let nothing = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/null")?;
    std::env::set_current_dir("/")?;
    setsid()?;
    dup2_stdin(&nothing)?;
    dup2_stdout(&nothing)?;
    dup2_stderr(&nothing)?;
    Ok(())
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub mod tests {
    use super::*;
    use crate::fs::tests::{Setup, quick, setup};
    use crate::fs::{Timing, Trigger};
    use crate::system;
    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::thread::JoinHandle;
    use std::time::Duration;
    use tempfile::TempDir;

    /// A real mount of a pretend library.
    pub struct Mounted {
        pub setup: Setup,
        folder: TempDir,
        server: Option<JoinHandle<io::Result<()>>>,
    }

    impl Mounted {
        pub fn new(timing: Timing) -> Self {
            Self::with(setup(timing))
        }

        pub fn with(setup: Setup) -> Self {
            let folder = tempfile::tempdir().unwrap();
            let core = Arc::clone(&setup.core);
            let mount_point = folder.path().to_owned();
            let (sender, receiver) = mpsc::channel();
            let server = std::thread::spawn(move || {
                let signals = SignalWatch::start(&core)?;
                let ready = || sender.send(()).unwrap();
                signals.serve(&core, &mount_point, ready)
            });
            receiver.recv_timeout(Duration::from_secs(20)).unwrap();
            Self {
                setup,
                folder,
                server: Some(server),
            }
        }

        pub fn path(&self, path: &str) -> PathBuf {
            self.folder.path().join(path)
        }
    }

    #[test]
    fn a_mount_in_use_can_end() {
        let result = |kind: io::ErrorKind| allow_busy(kind.into()).map_err(|error| error.kind());
        assert_eq!(result(io::ErrorKind::ResourceBusy), Ok(()));
        let other = io::ErrorKind::PermissionDenied;
        assert_eq!(result(other), Err(other));
    }

    #[test]
    fn signals_are_not_ignored_by_themselves() {
        assert!(!is_ignored(SIGTERM));
    }

    /// Until a signal has ended the program, nothing else may end it with another code.
    #[test]
    fn the_end_of_a_watch_waits_for_a_signal() {
        let setup = setup(quick());
        let watch = SignalWatch::start(&setup.core).unwrap();
        let mount = Arc::clone(&watch.mount);
        let handling_a_signal = lock(&mount);
        let end = std::thread::spawn(move || drop(watch));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!end.is_finished());
        drop(handling_a_signal);
        end.join().unwrap();
    }

    impl Drop for Mounted {
        fn drop(&mut self) {
            self.setup.core.stop();
            let path = std::env::var_os("PATH").unwrap();
            let program = system::unmount_program(Platform::HERE, &path).unwrap();
            // A program that another test is starting can hold it for a moment.
            fake_youtube::eventually("the unmount", || {
                system::unmount(Platform::HERE, &program, self.folder.path(), false).is_ok()
            });
            self.server.take().unwrap().join().unwrap().unwrap();
        }
    }

    #[test]
    fn a_mount_shows_up_in_the_mount_table_until_it_ends() {
        let mounted = Mounted::new(quick());
        let path = mounted.path("");
        let is_active = || {
            let table = Path::new(Platform::HERE.mounts());
            system::active_mounts(Platform::HERE, table).contains(&path)
        };
        assert!(is_active());
        assert_eq!(std::fs::read_dir(&path).unwrap().count(), 4);
        drop(mounted);
        assert!(!is_active());
    }

    #[test]
    fn a_busy_folder_gets_some_time() {
        let failed = |code: i32| {
            let text = format!("mount_nfs failed (exit status: {code}): it cannot");
            Err(io::Error::other(text))
        };
        let try_all = |patience, results: Vec<io::Result<i32>>| {
            let mut results = results.into_iter();
            let result = when_free(patience, || results.next().unwrap());
            (result.map_err(|error| error.to_string()), results.count())
        };
        let long = Duration::from_secs(60);
        let results = || vec![failed(16), failed(16), Ok(1), Ok(2)];
        assert_eq!(try_all(long, results()), (Ok(1), 1));
        let (result, left) = try_all(Duration::ZERO, results());
        assert!(result.unwrap_err().ends_with("16): it cannot"));
        assert_eq!(left, 3);
        // Waiting does not help here.
        let (result, left) = try_all(long, vec![failed(1), Ok(1)]);
        assert!(result.is_err());
        assert_eq!(left, 1);
    }

    #[test]
    fn a_mount_needs_a_folder() {
        let setup = setup(quick());
        let signals = SignalWatch::start(&setup.core).unwrap();
        let ready = || panic!("not mounted");
        let missing = Path::new("/no/such/folder");
        assert!(signals.serve(&setup.core, missing, ready).is_err());
    }

    #[test]
    fn a_cleared_cache_shows_up_in_a_mount() {
        let mounted = Mounted::new(quick());
        mounted.setup.core.start(false);
        assert_eq!(
            std::fs::read_dir(mounted.path("playlists"))
                .unwrap()
                .count(),
            1
        );
        mounted.setup.youtube.set_library(&[], &[]);
        mounted.setup.trigger(Trigger::Clear);
        fake_youtube::eventually("the empty library", || {
            std::fs::read_dir(mounted.path("playlists"))
                .unwrap()
                .count()
                == 0
        });
    }
}
