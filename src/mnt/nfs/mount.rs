//! Mounting and unmounting through `mount_nfs`.

use std::ffi::CStr;
use std::ffi::CString;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

use log::debug;
use log::error;
use log::info;
use nix::errno::Errno;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::exit_watcher;
use super::exit_watcher::ExitWatcher;
use super::exit_watcher::KernelTable;
use super::mount_nfs;
use super::options;
use super::service::Service;
use crate::MountOption;
use crate::SessionACL;
use crate::dev_fuse::DevFuse;
use crate::mnt::Unmount;
use crate::mnt::mount_table;
use crate::mnt::mount_table::Mounted;
use crate::mnt::mount_table::Presence;
use crate::mnt::mount_table::Unmounted;

const MOUNT_NFS: &str = "/sbin/mount_nfs";
/// How often the mount table is checked for an unmount by someone else
const WATCH_INTERVAL: Duration = Duration::from_millis(100);
/// How often `umount_impl` checks whether an unmount by someone else is over
const UNMOUNT_INTERVAL: Duration = Duration::from_millis(1);
/// How long `umount_impl` waits for that, which usually takes some milliseconds. Not for good, as
/// that unmount may itself wait for whoever called `umount_impl`
const UNMOUNT_WAIT: Duration = Duration::from_secs(if cfg!(test) { 3 } else { 10 });
/// How long `Mount::new` waits to see whether `mount_nfs` fails before the session could
/// answer it
const EARLY_FAILURE_WAIT: Duration = Duration::from_secs(10);
/// How long `wait_mounted` waits for `mount_nfs` once the session runs
const MOUNT_WAIT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// `mount_nfs` is running
    Mounting,
    /// Given up by `umount_impl` while `mount_nfs` ran: a mount that it makes all the same is
    /// undone
    Cancelled,
    Mounted,
    /// Being unmounted by `umount_impl`
    Unmounting,
    /// `mount_nfs` failed
    Failed,
    Unmounted,
}

#[derive(Debug)]
struct State {
    phase: Phase,
    error: Option<String>,
}

#[derive(Debug)]
struct Shared {
    state: Mutex<State>,
    changed: Condvar,
    service: Service,
    /// Where it was mounted. See `mounted_on` for where it is
    mountpoint: CString,
    /// What is mounted, as the mount table names it: the server and its export
    source: String,
    /// Unmounts the filesystem once this process has gone, with `MountOption::AutoUnmount`.
    /// Dismissed with the last reference to this, which the thread watching the mount keeps
    /// while it is mounted
    _exit_watcher: Option<ExitWatcher>,
}

impl Shared {
    fn set_phase(&self, phase: Phase) {
        self.state.lock().phase = phase;
        self.changed.notify_all();
    }

    fn phase(&self) -> Phase {
        self.state.lock().phase
    }

    /// Whether `mounted` is this mount, which its server and export tell from every other. Not its
    /// mount point: who renames a directory above that moves the mount along
    fn is_mounted_as(&self, mounted: &Mounted) -> bool {
        mounted.fstype.as_c_str() == c"nfs" && mounted.from.to_bytes() == self.source.as_bytes()
    }

    /// The path that this mount is on in `mounts`, or was mounted on if they do not list it
    fn mounted_on<'a>(&'a self, mounts: &'a [Mounted]) -> &'a CStr {
        let ours = mounts.iter().find(|mounted| self.is_mounted_as(mounted));
        ours.map_or(&self.mountpoint, |mounted| &mounted.on)
    }

    /// What the mount table says of this mount, where it can be read. Asks nothing of the
    /// mount itself, which could block on the server
    fn presence(&self) -> Option<Presence> {
        Some(self.presence_in(&mount_table::mounts()?))
    }

    fn presence_in(&self, mounts: &[Mounted]) -> Presence {
        let ours = |mounted: &Mounted| self.is_mounted_as(mounted);
        mount_table::presence(mounts, self.mounted_on(mounts), ours)
    }

    /// Taken to be mounted where the mount table does not tell: a session that outlives its
    /// mount is harmless, ending a live one not
    fn is_mounted(&self) -> bool {
        self.presence() != Some(Presence::Gone)
    }

    /// Whether the filesystem has been unmounted, and nothing asks anything of the server any more.
    ///
    /// The mount table leaves a mount out from the moment someone starts to unmount it. But the
    /// client goes on: it closes its session with the server, and an unmount that fails, as of a
    /// filesystem in use, leaves it mounted. Were the server to stop meanwhile, macOS would wait
    /// for it until its dead timeout. It is done with the server once it closes its connection
    fn is_unmounted(&self) -> bool {
        !self.is_mounted() && !self.service.has_client()
    }
}

#[derive(Debug)]
pub(crate) struct MountImpl {
    shared: Arc<Shared>,
    /// The thread that runs `mount_nfs`, then watches the mount
    watcher: Option<JoinHandle<()>>,
}

impl MountImpl {
    pub(crate) fn new(
        mountpoint: &Path,
        options: &[MountOption],
        acl: SessionACL,
    ) -> io::Result<(Arc<DevFuse>, MountImpl)> {
        // As the mount table names it, so that the watcher can find it there
        let canonical = std::fs::canonicalize(mountpoint).map_err(|err| {
            super::super::context(format_args!("mountpoint {}", mountpoint.display()), err)
        })?;
        let mountpoint = CString::new(canonical.as_os_str().as_bytes())
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;

        let (device, service) = Service::start(options, acl)?;
        // The server, which mount_nfs takes a socket's path in angle brackets for, and its
        // export, by its path under the pseudo-root. The mount table names both so
        let source = format!("<{}>:{}", service.socket().display(), service.export_path());
        // Before the mount is made, so that it never outlives this process unwatched. Found in
        // the mount table by its source, which no other mount has
        let exit_watcher = options
            .contains(&MountOption::AutoUnmount)
            .then(|| {
                let table = KernelTable::new(&source)?;
                ExitWatcher::spawn(table, exit_watcher::INTERVAL)
            })
            .transpose()
            .inspect_err(|_| {
                service.stop();
                service.join();
            })?;
        let mut command = Command::new(MOUNT_NFS);
        command
            .arg("-o")
            .arg(options::mount_nfs(options).join(","))
            .arg(&source)
            .arg(&canonical);

        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                phase: Phase::Mounting,
                error: None,
            }),
            changed: Condvar::new(),
            service,
            mountpoint,
            source,
            _exit_watcher: exit_watcher,
        });
        let watcher = {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("fuser-nfs-mount".to_string())
                .spawn(move || mount_and_watch(&shared, command))
        };
        let watcher = watcher.inspect_err(|_| {
            shared.service.stop();
            shared.service.join();
        })?;
        let mut mount = MountImpl {
            shared,
            watcher: Some(watcher),
        };
        if let Some(err) = mount.early_failure() {
            let _ = mount.umount_impl(Unmount::Final);
            return Err(err);
        }
        Ok((device, mount))
    }

    /// Waits a while for `mount_nfs` to fail, if it will, so that `new` can say so.
    ///
    /// `mount_nfs` cannot finish before the session runs, as the kernel's first calls need the
    /// filesystem to answer. But most failures, such as a refused mount(2), come before those
    /// calls: so this waits until they are made, which the FUSE requests after FUSE_INIT show
    fn early_failure(&self) -> Option<io::Error> {
        let shared = &self.shared;
        let deadline = Instant::now() + EARLY_FAILURE_WAIT;
        while shared.phase() == Phase::Mounting
            && shared.service.submitted() < 2
            && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        (shared.phase() == Phase::Failed).then(|| self.error())
    }

    fn error(&self) -> io::Error {
        io::Error::other(
            self.shared
                .state
                .lock()
                .error
                .clone()
                .unwrap_or_else(|| "mount_nfs failed".to_string()),
        )
    }

    /// Waits for `mount_nfs` to finish, which needs the session to run
    pub(crate) fn wait_mounted(&self) -> io::Result<()> {
        let deadline = Instant::now() + MOUNT_WAIT;
        let mut state = self.shared.state.lock();
        while state.phase == Phase::Mounting {
            if self
                .shared
                .changed
                .wait_until(&mut state, deadline)
                .timed_out()
            {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "mount_nfs did not finish",
                ));
            }
        }
        if state.phase == Phase::Failed {
            drop(state);
            return Err(self.error());
        }
        Ok(())
    }

    /// Why `mount_nfs` failed, if it has: the session is ended with an error when it does
    pub(crate) fn outcome(&self) -> io::Result<()> {
        if self.shared.phase() == Phase::Failed {
            return Err(self.error());
        }
        Ok(())
    }

    pub(crate) fn umount_impl(&mut self, how: Unmount) -> io::Result<()> {
        let mut state = self.shared.state.lock();
        match state.phase {
            Phase::Mounting => {
                // The kernel's calls fail once the session has gone, which fails mount_nfs
                state.phase = Phase::Cancelled;
                drop(state);
                self.shared.service.stop();
            }
            Phase::Mounted => {
                state.phase = Phase::Unmounting;
                drop(state);
                let shared = &self.shared;
                // One that someone else unmounted since the watcher last looked is left
                // alone, with whatever is mounted there by now
                let ours = |mounted: &Mounted| shared.is_mounted_as(mounted);
                let deadline = Instant::now() + UNMOUNT_WAIT;
                let unmounted = loop {
                    let mounts = mount_table::mounts();
                    let mountpoint = shared.mounted_on(mounts.as_deref().unwrap_or_default());
                    let unmounted = mount_table::unmount_filesystem(
                        mounts.as_deref(),
                        mountpoint,
                        Some(ours),
                        how,
                    );
                    // Someone else's unmount may not be over: see `Shared::is_unmounted`. Once it
                    // is, the client has gone, or the table lists the filesystem again
                    if unmounted != Ok(Unmounted::Before) || !shared.service.has_client() {
                        break unmounted;
                    }
                    if Instant::now() >= deadline {
                        break Err(Errno::EBUSY);
                    }
                    std::thread::sleep(UNMOUNT_INTERVAL);
                };
                if let Err(err) = unmounted {
                    // Still mounted, and still served: the watcher ends the session once
                    // whoever holds it busy lets go and it is unmounted
                    shared.set_phase(Phase::Mounted);
                    return Err(io::Error::from(err));
                }
                shared.set_phase(Phase::Unmounted);
                shared.service.stop();
            }
            Phase::Cancelled | Phase::Unmounting | Phase::Failed | Phase::Unmounted => {
                drop(state);
                self.shared.service.stop();
            }
        }
        if let Some(watcher) = self.watcher.take() {
            let _ = watcher.join();
        }
        self.shared.service.join();
        Ok(())
    }
}

/// Runs `mount_nfs`, then watches for the filesystem to be unmounted by someone else
fn mount_and_watch(shared: &Shared, mut command: Command) {
    debug!("Running {command:?}");
    let ran = run_mount_nfs(shared, &mut command);
    let mut state = shared.state.lock();
    // Under the lock that `umount_impl` gives the mount up under, so that it either sees the
    // mount, or has it undone here
    let cancelled = state.phase == Phase::Cancelled;
    // Stopped for a mount given up, `mount_nfs` did not fail it
    let failure = ran.err().filter(|_| !cancelled);
    if cancelled || failure.is_some() {
        drop(state);
        // It may have mounted all the same, as when it is killed once it has: undo it
        unmount_unserved(shared);
        let Some(failure) = failure else {
            shared.set_phase(Phase::Unmounted);
            return;
        };
        error!("{failure}");
        {
            let mut state = shared.state.lock();
            state.error = Some(failure);
            state.phase = Phase::Failed;
        }
        shared.changed.notify_all();
        // So that the session ends, with an error
        shared.service.fail();
        return;
    }
    info!("Mounted {:?}", shared.mountpoint);
    state.phase = Phase::Mounted;
    drop(state);
    shared.changed.notify_all();
    watch(shared);
}

/// Waits for the filesystem to be unmounted, and ends the session if that was by someone else
fn watch(shared: &Shared) {
    let mut state = shared.state.lock();
    loop {
        match state.phase {
            Phase::Mounted => {
                if shared.is_unmounted() {
                    state.phase = Phase::Unmounted;
                    drop(state);
                    shared.changed.notify_all();
                    info!("{:?} was unmounted", shared.mountpoint);
                    shared.service.stop();
                    return;
                }
            }
            Phase::Unmounting => {}
            Phase::Mounting | Phase::Cancelled | Phase::Failed | Phase::Unmounted => return,
        }
        shared.changed.wait_for(&mut state, WATCH_INTERVAL);
    }
}

/// Undoes the mount, if it was made, where nothing is going to serve it: it was cancelled, or
/// `mount_nfs` failed
fn unmount_unserved(shared: &Shared) {
    // By force, as an orderly unmount would wait for a server that has stopped: so only
    // where the mount table tells that the path names this mount
    let mounts = mount_table::mounts().unwrap_or_default();
    if shared.presence_in(&mounts) == Presence::Mounted {
        let force = nix::mount::MntFlags::MNT_FORCE;
        let _ = nix::mount::unmount(shared.mounted_on(&mounts), force);
    }
}

/// Runs `mount_nfs`, killing it if the mount is cancelled meanwhile: its calls may otherwise
/// wait long for a server that has stopped
fn run_mount_nfs(shared: &Shared, command: &mut Command) -> Result<(), String> {
    let child = command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("running {MOUNT_NFS}: {err}"))?;
    match mount_nfs::wait(child, || shared.phase() == Phase::Cancelled) {
        Ok((status, _)) if status.success() => Ok(()),
        Ok((status, output)) => Err(format!("mount_nfs failed ({status}): {}", output.trim())),
        // Gone, but someone else was told how it ended, as when the process ignores SIGCHLD:
        // whether the filesystem is mounted is what there is to go by
        Err(_) if shared.is_mounted() => Ok(()),
        Err(err) => Err(format!("waiting for {MOUNT_NFS}: {err}")),
    }
}

#[cfg(test)]
mod test {
    use std::os::unix::net::UnixStream;
    use std::time::UNIX_EPOCH;

    use super::*;
    use crate::Config;
    use crate::FileAttr;
    use crate::FileHandle;
    use crate::FileType;
    use crate::Filesystem;
    use crate::INodeNo;
    use crate::ReplyAttr;
    use crate::Request;

    /// Far longer than anything here takes
    const FINISHED_WITHIN: Duration = Duration::from_secs(10);

    /// A mount that the mount table does not list, as one that someone else is unmounting, and
    /// its client, which is connected to the server still
    fn being_unmounted() -> (Arc<Shared>, UnixStream) {
        let options = [MountOption::FSName("fs".to_string())];
        let (_, service) = Service::start(&options, SessionACL::Owner).unwrap();
        let client = UnixStream::connect(service.socket()).unwrap();
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                phase: Phase::Mounted,
                error: None,
            }),
            changed: Condvar::new(),
            source: format!("<{}>:{}", service.socket().display(), service.export_path()),
            service,
            mountpoint: c"/nothing/is/mounted/here".to_owned(),
            _exit_watcher: None,
        });
        let deadline = Instant::now() + FINISHED_WITHIN;
        while !shared.service.has_client() {
            assert!(Instant::now() < deadline, "the server took no client");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(!shared.is_mounted());
        (shared, client)
    }

    /// Checks that `work` waits for the client to go, and is served until then
    fn ends_with_the_client(
        shared: &Arc<Shared>,
        client: UnixStream,
        work: impl FnOnce() + Send + 'static,
    ) {
        let running = std::thread::spawn(work);
        std::thread::sleep(3 * WATCH_INTERVAL);
        assert!(!running.is_finished());
        assert!(shared.service.has_client(), "the server has stopped");
        assert_ne!(shared.phase(), Phase::Unmounted);
        drop(client);
        let deadline = Instant::now() + FINISHED_WITHIN;
        while !running.is_finished() {
            assert!(
                Instant::now() < deadline,
                "waits, though the client has gone"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        running.join().unwrap();
        assert_eq!(shared.phase(), Phase::Unmounted);
        // Stopped: it takes no other client
        shared.service.join();
        assert!(UnixStream::connect(shared.service.socket()).is_err());
    }

    #[test]
    fn a_mount_is_served_until_someone_elses_unmount_is_over() {
        let (shared, client) = being_unmounted();
        let watched = shared.clone();
        ends_with_the_client(&shared, client, move || watch(&watched));
    }

    #[test]
    fn a_mount_is_found_where_a_rename_has_moved_it() {
        let (shared, _client) = being_unmounted();
        let mounted = |fstype: &CStr, on: &CStr, from: &str| Mounted {
            fsid: [0, 0],
            fstype: fstype.to_owned(),
            on: on.to_owned(),
            from: CString::new(from).unwrap(),
        };
        let ours = mounted(c"nfs", c"/moved/here", &shared.source);
        // On the path that it was mounted on, another one by now
        let other = mounted(c"nfs", &shared.mountpoint, "<another>:/fs");
        let kind = mounted(c"apfs", c"/a/disk", &shared.source);
        let mut mounts = vec![other.clone(), kind.clone(), ours];
        assert_eq!(shared.mounted_on(&mounts), c"/moved/here");
        assert_eq!(shared.presence_in(&mounts), Presence::Mounted);
        mounts.push(mounted(c"nfs", c"/moved/here", "<another>:/fs"));
        assert_eq!(shared.presence_in(&mounts), Presence::Covered);
        let others = [other, kind];
        assert_eq!(shared.mounted_on(&others), &*shared.mountpoint);
        assert_eq!(shared.presence_in(&others), Presence::Gone);
    }

    /// An empty root
    struct RootFs;

    impl Filesystem for RootFs {
        fn getattr(
            &self,
            _req: &Request,
            _ino: INodeNo,
            _fh: Option<FileHandle>,
            reply: ReplyAttr,
        ) {
            let attr = FileAttr {
                ino: INodeNo::ROOT,
                size: 0,
                blocks: 0,
                atime: UNIX_EPOCH,
                mtime: UNIX_EPOCH,
                ctime: UNIX_EPOCH,
                crtime: UNIX_EPOCH,
                kind: FileType::Directory,
                perm: 0o755,
                nlink: 1,
                uid: nix::unistd::geteuid().as_raw(),
                gid: nix::unistd::getegid().as_raw(),
                rdev: 0,
                flags: 0,
                blksize: 512,
            };
            reply.attr(&Duration::from_secs(1), &attr);
        }
    }

    /// Where a rename has moved it, and no other mount
    #[test]
    fn a_mount_that_nothing_is_going_to_serve_is_unmounted() {
        let dir = tempfile::tempdir().unwrap();
        let on = dir.path().canonicalize().unwrap();
        let on = CString::new(on.as_os_str().as_bytes()).unwrap();
        let _session = crate::spawn_mount(RootFs, dir.path(), &Config::default()).unwrap();
        let listed = || Mounted::on(&mount_table::mounts().unwrap(), &on).cloned();
        let mounted = listed().unwrap();

        let (mut shared, _client) = being_unmounted();
        let unserved = Arc::get_mut(&mut shared).unwrap();
        let elsewhere = std::mem::replace(&mut unserved.mountpoint, on.clone());
        unmount_unserved(unserved);
        assert_eq!(listed(), Some(mounted.clone()), "another mount");

        unserved.mountpoint = elsewhere;
        unserved.source = mounted.from.into_string().unwrap();
        unmount_unserved(unserved);
        assert_eq!(listed(), None);
    }

    /// Someone else's unmount can wait for whoever unmounts here, as for a callback of the
    /// filesystem
    #[test]
    fn unmounting_does_not_wait_for_good() {
        let (shared, client) = being_unmounted();
        let mut mount = MountImpl {
            shared: shared.clone(),
            watcher: None,
        };
        let error = mount.umount_impl(Unmount::Final).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ResourceBusy);
        // It can be tried again, and is served until then
        assert_eq!(shared.phase(), Phase::Mounted);
        assert!(shared.service.has_client());
        drop(client);
        mount.umount_impl(Unmount::Final).unwrap();
        assert_eq!(shared.phase(), Phase::Unmounted);
    }

    #[test]
    fn unmounting_waits_until_someone_elses_unmount_is_over() {
        for how in [Unmount::Orderly, Unmount::Final] {
            let (shared, client) = being_unmounted();
            let mut mount = MountImpl {
                shared: shared.clone(),
                watcher: None,
            };
            ends_with_the_client(&shared, client, move || mount.umount_impl(how).unwrap());
        }
    }
}
