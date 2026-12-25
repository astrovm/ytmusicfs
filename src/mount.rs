//! Serving the library at a mount point until someone unmounts it or stops the program.

use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fuser::{Config, MountOption, Session, SessionUnmounter};
use log::info;
use nix::unistd::{dup2_stderr, dup2_stdin, dup2_stdout, setsid};
use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
use signal_hook::iterator::{Handle, Signals};

use crate::fs::Core;
use crate::util::lock;

/// The kernel keeps a mount alive for files that are still open. After a signal, their users
/// get this long to close them.
const GRACE: Duration = Duration::from_secs(2);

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
        let wanted = signals_to_watch(&std::fs::read_to_string("/proc/self/status")?);
        let mut signals = Signals::new(wanted)?;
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
                    let result = mount.unmounter.unmount();
                    std::thread::sleep(GRACE);
                    // Usually the program has ended by now.
                    let _sent = mount.ended.send(result);
                }
            })?;
        Ok(watch)
    }

    /// Mounts, calls `ready`, and serves requests until the mount ends.
    pub fn serve(
        &self,
        core: &Arc<Core>,
        mount_point: &Path,
        ready: impl FnOnce(),
    ) -> io::Result<()> {
        let mut config = Config::default();
        config.mount_options = vec![MountOption::FSName("ytmusicfs".into()), MountOption::RO];
        let (ended, end) = mpsc::channel();
        let session = {
            // A signal that arrives now waits until there is something to unmount.
            let mut mount = lock(&self.mount);
            let filesystem = crate::fuse::Fuse::new(Arc::clone(core));
            let mut session = Session::new(filesystem, mount_point, &config)?;
            *mount = Some(Mount {
                unmounter: session.unmount_callable(),
                ended: ended.clone(),
            });
            session
        };
        std::thread::Builder::new()
            .name("fuse".into())
            .spawn(move || {
                // Fails when nobody waits for the end anymore.
                let _sent = ended.send(session.run());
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

/// The signals that end a mount, except those this program was started to ignore: `nohup` and
/// similar programs ask to go on after them.
fn signals_to_watch(status: &str) -> Vec<i32> {
    let mut lines = status.lines();
    let ignored = lines.find_map(|line| line.strip_prefix("SigIgn:"));
    // One bit for each signal.
    let ignored = ignored.and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok());
    let mut signals = vec![SIGHUP, SIGINT, SIGTERM];
    signals.retain(|signal| ignored.unwrap_or(0) >> (signal - 1) & 1 == 0);
    signals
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
    fn signals_that_were_ignored_stay_ignored() {
        let signals = |ignored: &str| {
            let status = format!("SigBlk:\tffffffffffffffff\nSigIgn:\t{ignored}\nSigCgt:\t0\n");
            signals_to_watch(&status)
        };
        assert_eq!(signals("0000000000000000"), [SIGHUP, SIGINT, SIGTERM]);
        assert_eq!(signals("0000000000001001"), [SIGINT, SIGTERM]);
        assert_eq!(signals("0000000000001002"), [SIGHUP, SIGTERM]);
        assert_eq!(signals("0000000000005000"), [SIGHUP, SIGINT]);
        assert_eq!(signals("0000000000004003"), [0; 0]);
        assert_eq!(signals("x"), [SIGHUP, SIGINT, SIGTERM]);
        assert_eq!(signals_to_watch(""), [SIGHUP, SIGINT, SIGTERM]);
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
            let program = system::unmount_program(&path).unwrap();
            // A program that another test is starting can hold it for a moment.
            fake_youtube::eventually("the unmount", || {
                system::unmount(&program, self.folder.path()).is_ok()
            });
            self.server.take().unwrap().join().unwrap().unwrap();
        }
    }

    #[test]
    fn a_mount_shows_up_in_the_mount_table_until_it_ends() {
        let mounted = Mounted::new(quick());
        let path = mounted.path("");
        let is_active = || {
            let active = system::active_mounts(Path::new("/proc/self/mountinfo"));
            active.contains(&path)
        };
        assert!(is_active());
        assert_eq!(std::fs::read_dir(&path).unwrap().count(), 4);
        drop(mounted);
        assert!(!is_active());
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
