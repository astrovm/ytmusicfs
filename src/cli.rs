//! The `ytmusicfs` command.

use std::ffi::{OsStr, OsString};
use std::fmt::Display;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command as Process, ExitCode, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{ArgAction, Args, Parser, Subcommand, ValueEnum};
use log::{error, info};
use serde_json::{Value, json};

use crate::browsers::{self, Guard};
use crate::config::{self, BROWSER, Config, MOUNT_POINT};
use crate::fs::{Core, Settings, Timing, Trigger, VERSION};
use crate::mount::{SignalWatch, leave_terminal};
use crate::repair::Plan;
use crate::service::{self, Action};
use crate::system::{self, FILES_AND_FOLDERS, Platform, Privacy};
use crate::tools::{self, Tools};
use crate::{audio, logging, player, skins, store};

const JS_RUNTIMES: [&str; 4] = ["node", "bun", "deno", "qjs"];
const MOUNT_HINT: &str = "ytmusicfs mount --mount-point ~/Music/ytmusic --browser brave";
/// A background mount prints this once it works. The command that started it then ends.
const READY: &str = "ytmusicfs: ready";
/// Between looking whether an old mount is gone.
const MOUNT_POLL: Duration = Duration::from_millis(100);

/// The computer a command runs on. Tests use a pretend one.
#[derive(Clone, Debug)]
pub struct Host {
    pub home: PathBuf,
    pub current_dir: PathBuf,
    /// Where programs are looked up.
    pub path: OsString,
    pub platform: Platform,
    /// The mount table, as [`Platform::mounts`] describes it.
    pub mounts: PathBuf,
    /// Says which distribution or version this is.
    pub release: PathBuf,
    /// The address of YouTube Music.
    pub origin: String,
    /// The address of the museum of skins.
    pub museum: String,
    /// Where a service finds this program later.
    pub program: PathBuf,
    pub tools: Tools,
    pub timing: Timing,
    pub privacy: Privacy,
}

/// Where a command reads answers and prints results.
pub struct Terminal<'a> {
    pub input: &'a mut dyn BufRead,
    pub output: &'a mut (dyn Write + Send),
    pub errors: &'a mut (dyn Write + Send),
}

impl Terminal<'_> {
    pub fn print(&mut self, line: impl Display) -> io::Result<()> {
        writeln!(self.output, "{line}")
    }

    /// Prints what is wrong with what the user asked for.
    pub fn complain(&mut self, line: impl Display) -> io::Result<()> {
        writeln!(self.errors, "{line}")
    }
}

#[derive(Parser)]
#[command(
    name = "ytmusicfs",
    display_name = "YTMusicFS",
    about = "YTMusicFS - Mount YouTube Music as a filesystem",
    version,
    disable_version_flag = true,
    infer_long_args = true
)]
struct Cli {
    /// Print the version
    #[arg(short = 'v', long, action = ArgAction::Version)]
    version: Option<bool>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct Common {
    /// Cache directory
    #[arg(short, long, global = true)]
    cache_dir: Option<PathBuf>,
    /// Enable debug logging
    #[arg(short, long, global = true)]
    debug: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Mount YouTube Music filesystem
    Mount {
        /// Mount point directory
        #[arg(short, long)]
        mount_point: Option<PathBuf>,
        /// Run in foreground
        #[arg(short, long)]
        foreground: bool,
        /// Write the log file also when running in foreground
        #[arg(long)]
        log: bool,
        /// Browser to use for cookies (e.g., 'chrome', 'firefox', 'brave')
        #[arg(short, long)]
        browser: Option<String>,
        /// Leave the terminal once the mount works
        #[arg(long, hide = true)]
        background_child: bool,
        #[command(flatten)]
        common: Common,
    },
    /// Unmount YouTube Music filesystem
    Unmount {
        /// Mount point directory. Defaults to the active ytmusicfs mount.
        #[arg(short, long)]
        mount_point: Option<PathBuf>,
        #[command(flatten)]
        common: Common,
    },
    /// Download yt-dlp and Deno, or update them
    Setup {
        #[command(flatten)]
        common: Common,
    },
    /// Show YTMusicFS status
    Status {
        /// Print everything as JSON, for other programs
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        common: Common,
    },
    /// Show or update saved config
    Config {
        #[command(flatten)]
        common: Common,
        #[command(subcommand)]
        action: ConfigAction,
    },
    /// Check local setup
    Doctor {
        #[command(flatten)]
        common: Common,
    },
    /// Replace unavailable liked-song IDs with verified playable matches
    Repair {
        #[command(flatten)]
        common: Common,
    },
    /// Play songs for the window, which asks through standard input
    #[command(hide = true)]
    Player {
        #[command(flatten)]
        common: Common,
    },
    /// Download a skin of the Winamp Skin Museum for the window
    #[command(hide = true)]
    Skin {
        /// What the museum calls it
        id: String,
        /// The SHA-256 of the file
        checksum: String,
        /// Where to save it
        file: PathBuf,
        #[command(flatten)]
        common: Common,
    },
    /// Inspect or clear cache
    Cache {
        #[command(flatten)]
        common: Common,
        #[command(subcommand)]
        action: CacheAction,
    },
    /// Show recent logs
    Logs {
        /// Print the last N log lines
        #[arg(long, value_name = "N", default_value_t = 50,
              value_parser = clap::value_parser!(u32).range(1..))]
        tail: u32,
        /// Print the log file path
        #[arg(long)]
        path: bool,
        /// Enable debug logging
        #[arg(short, long)]
        debug: bool,
    },
    /// Manage the mount that starts at login
    Service {
        /// Enable debug logging
        #[arg(short, long, global = true)]
        debug: bool,
        #[command(subcommand)]
        action: ServiceAction,
    },
}

#[derive(Subcommand)]
enum ConfigAction {
    /// Show saved config
    Show,
    /// Set saved config
    Set { key: Setting, value: String },
}

#[derive(Clone, Copy, ValueEnum)]
enum Setting {
    Browser,
    MountPoint,
}

#[derive(Clone, Copy, Subcommand)]
enum CacheAction {
    /// Show cache stats
    Stats,
    /// Clear cache files
    Clear,
    /// Clear metadata cache but keep cached audio
    Refresh,
}

#[derive(Clone, Copy, Subcommand)]
enum ServiceAction {
    /// Install and enable the user service without starting it
    Install,
    /// Disable and remove the user service without stopping it
    Uninstall,
    /// Start the user service
    Start,
    /// Stop the user service
    Stop,
    /// Restart the user service
    Restart,
    /// Show user service status
    Status,
}

/// Runs the command this program was started with. `origin` is where YouTube Music is, and
/// `museum` where the skins are.
pub fn main(origin: &str, museum: &str) -> ExitCode {
    let Some(home) = std::env::var_os("HOME").filter(|home| !home.is_empty()) else {
        eprintln!("HOME is not set");
        return ExitCode::FAILURE;
    };
    let home = PathBuf::from(home);
    let tools = Tools::new(&home, tools::ORIGIN);
    let variable = |name| std::env::var_os(name).map(PathBuf::from);
    let host = Host {
        home,
        current_dir: std::env::current_dir().unwrap_or_else(|_| "/".into()),
        path: tools.path(),
        platform: Platform::HERE,
        mounts: Platform::HERE.mounts().into(),
        release: Platform::HERE.release().into(),
        origin: origin.to_owned(),
        museum: museum.to_owned(),
        program: system::lasting_program(
            &std::env::current_exe().unwrap_or_default(),
            variable("APPDIR").as_deref(),
            variable("APPIMAGE").as_deref(),
        ),
        tools,
        timing: Timing::default(),
        privacy: Privacy {
            has_app: system::has_app,
            refuses: system::refuses,
            in_terminal: system::in_terminal(|name| std::env::var_os(name)),
        },
    };
    let mut terminal = Terminal {
        input: &mut io::stdin().lock(),
        output: &mut io::stdout(),
        errors: &mut io::stderr(),
    };
    ExitCode::from(run(std::env::args_os().collect(), &host, &mut terminal))
}

/// Runs one command and returns its exit code.
pub fn run(arguments: Vec<OsString>, host: &Host, terminal: &mut Terminal) -> u8 {
    let command = match Cli::try_parse_from(&arguments) {
        Ok(cli) => cli.command,
        Err(error) => {
            let stream = if error.use_stderr() {
                &mut terminal.errors
            } else {
                &mut terminal.output
            };
            let _printed = write!(stream, "{}", error.render());
            return u8::try_from(error.exit_code()).unwrap_or(2);
        }
    };
    if let Err(error) = command.start_logging(host) {
        // The log cannot say it.
        let _printed = terminal.complain(format!("Failed to open the log: {error:#}"));
        return 1;
    }
    command
        .run(&arguments, host, terminal)
        .unwrap_or_else(|error| {
            error!("{error:#}");
            1
        })
}

impl Command {
    fn start_logging(&self, host: &Host) -> Result<()> {
        // `logs` should not add lines to what it shows, and a mount in the foreground leaves
        // its lines to whoever started it, unless that is the service.
        let (debug, to_file) = match self {
            Self::Mount {
                foreground,
                log,
                common,
                ..
            } => (common.debug, *log || !foreground),
            Self::Unmount { common, .. }
            | Self::Setup { common }
            | Self::Status { common, .. }
            | Self::Config { common, .. }
            | Self::Doctor { common }
            | Self::Repair { common }
            | Self::Player { common }
            | Self::Skin { common, .. }
            | Self::Cache { common, .. } => (common.debug, true),
            Self::Logs { debug, .. } => (*debug, false),
            Self::Service { debug, .. } => (*debug, true),
        };
        let json = matches!(self, Self::Status { json: true, .. } | Self::Player { .. });
        let file = config::log_file(&host.home);
        logging::init(debug, to_file.then_some(&file), json)
            .with_context(|| format!("Failed to write {}", file.display()))
    }

    fn run(self, arguments: &[OsString], host: &Host, terminal: &mut Terminal) -> Result<u8> {
        let config = |common: Common| {
            let folder = common.cache_dir.map(|path| host.resolve(&path));
            Config::new(&host.home, folder).context("Failed to create the config folders")
        };
        match self {
            Self::Mount {
                foreground: false,
                background_child: false,
                ..
            } => mount_in_background(arguments, terminal),
            Self::Mount {
                mount_point,
                browser,
                background_child,
                common,
                ..
            } => mount(
                host,
                &config(common)?,
                mount_point,
                browser,
                background_child,
            ),
            Self::Unmount {
                mount_point,
                common,
            } => unmount(host, &config(common)?, mount_point),
            Self::Setup { .. } => setup(host, terminal),
            Self::Status { json, common } => {
                let config = config(common)?;
                if json {
                    terminal.print(report(host, &config))?;
                    return Ok(0);
                }
                status(host, &config, terminal)
            }
            Self::Config { common, action } => settings(host, &config(common)?, action, terminal),
            Self::Doctor { common } => doctor(host, &config(common)?, terminal),
            Self::Repair { common } => repair(host, &config(common)?, terminal),
            Self::Player { common } => play(host, &config(common)?, terminal),
            Self::Skin {
                id, checksum, file, ..
            } => {
                skins::download(&host.museum, &id, &checksum, &host.resolve(&file))
                    .context("Cannot download this skin")?;
                Ok(0)
            }
            Self::Cache { common, action } => cache(host, &config(common)?, action, terminal),
            Self::Logs { tail, path, .. } => {
                logs(&config::log_file(&host.home), tail, path, terminal)
            }
            Self::Service { action, .. } => service(host, action, terminal),
        }
    }
}

impl Host {
    fn resolve(&self, path: &Path) -> PathBuf {
        system::resolve(path, &self.home, &self.current_dir)
    }

    /// The text that says which distribution or version this is.
    fn release(&self) -> String {
        std::fs::read_to_string(&self.release).unwrap_or_default()
    }

    /// Whether the system has what a mount needs.
    fn can_mount(&self) -> bool {
        match self.platform {
            Platform::Linux => self.unmount_program().is_some(),
            Platform::Mac => system::is_new_mac(&self.release()),
        }
    }

    fn unmount_program(&self) -> Option<PathBuf> {
        system::unmount_program(self.platform, &self.path)
    }

    fn active_mounts(&self) -> Vec<PathBuf> {
        system::active_mounts(self.platform, &self.mounts)
    }

    fn active_mount(&self) -> Option<PathBuf> {
        self.active_mounts().into_iter().next()
    }

    /// The mount that a new one would meet. On a Mac, a folder goes away a moment after its
    /// program, and launchd can start the next one before that.
    fn lasting_mount(&self) -> Option<PathBuf> {
        let start = Instant::now();
        loop {
            let active = self.active_mount()?;
            if self.reach(&active).is_ok() || start.elapsed() > self.timing.shutdown {
                return Some(active);
            }
            std::thread::sleep(MOUNT_POLL);
        }
    }

    fn reach(&self, mount_point: &Path) -> io::Result<()> {
        system::reach(self.platform, &self.mounts, mount_point)
    }

    /// Fails when there is a mount already.
    fn check_free(&self) -> Result<()> {
        if let Some(active) = self.lasting_mount() {
            bail!(
                "YTMusicFS is already mounted at {}. Run: ytmusicfs unmount",
                active.display()
            );
        }
        Ok(())
    }

    fn guard(&self, browser: &str) -> Option<Guard> {
        Guard::new(self.platform, &self.home, self.privacy, browser)
    }

    fn browsers(&self) -> Vec<Value> {
        browsers::installed(self.platform, &self.home, self.privacy)
    }

    fn core(&self, config: &Config, browser: &str) -> Result<Arc<Core>> {
        let ytdlp = system::which("yt-dlp", &self.path)
            .context("Missing yt-dlp in PATH. Run: ytmusicfs setup")?;
        Core::new(Settings {
            cache_dir: config.cache_dir.clone(),
            browser: browser.to_owned(),
            guard: self.guard(browser),
            origin: self.origin.clone(),
            ytdlp,
            tools: self.tools.clone(),
            timing: self.timing.clone(),
        })
    }
}

/// Starts the mount as another process, shows what it prints, and ends once it works.
fn mount_in_background(arguments: &[OsString], terminal: &mut Terminal) -> Result<u8> {
    let program = std::env::current_exe()?;
    let mut child = Process::new(program)
        .args(arguments.iter().skip(1))
        .arg("--background-child")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()?;
    let output = child.stdout.take().context("No output from the mount")?;
    for line in BufReader::new(output).lines() {
        let line = line?;
        if line == READY {
            return Ok(0);
        }
        // The mount goes on when nobody reads this.
        let _printed = terminal.print(line);
    }
    let code = child.wait()?.code();
    Ok(code.and_then(|code| u8::try_from(code).ok()).unwrap_or(1))
}

fn create_mount_point(host: &Host, folder: &Path) -> Result<()> {
    let created = std::fs::create_dir_all(folder);
    // A Mac has folders, such as Documents, that programs may only use when someone allows it.
    let mut nearest = folder.ancestors().filter(|folder| folder.exists());
    if host.platform == Platform::Mac && nearest.next().is_some_and(host.privacy.refuses) {
        bail!(
            "macOS does not let YTMusicFS use {}. Choose another folder, or allow this one for {} \
             in {FILES_AND_FOLDERS}.",
            folder.display(),
            host.privacy.who()
        );
    }
    created.with_context(|| format!("Failed to create {}", folder.display()))
}

fn mount(
    host: &Host,
    config: &Config,
    mount_point: Option<PathBuf>,
    browser: Option<String>,
    background: bool,
) -> Result<u8> {
    info!("YTMusicFS version {VERSION}");
    let mut saved = config.load();
    let mount_point = mount_point.or_else(|| config::text(&saved, MOUNT_POINT).map(PathBuf::from));
    let browser = browser.or_else(|| config::text(&saved, BROWSER));
    let (Some(mount_point), Some(browser)) = (mount_point, browser) else {
        bail!("Missing mount settings. Run: {MOUNT_HINT}");
    };
    host.check_free()?;
    let mount_point = host.resolve(&mount_point);
    create_mount_point(host, &mount_point)?;

    let core = host.core(config, &browser)?;
    let result = (|| {
        let signals = SignalWatch::start(&core)?;
        let refresh_folders = core.load_or_update()?;
        // Another one can have started meanwhile. Only one at a time looks and mounts.
        let turn = config.take_turn("mount");
        host.check_free()?;
        info!("Mounting at {}", mount_point.display());
        signals.serve(&core, &mount_point, || {
            drop(turn);
            saved.insert(MOUNT_POINT.into(), json!(mount_point.to_string_lossy()));
            saved.insert(BROWSER.into(), json!(browser));
            let settings = config.save(&saved);
            let mount = config.save_mount(&mount_point, &browser);
            for error in [settings, mount].into_iter().filter_map(Result::err) {
                error!("Failed to save the settings: {error}");
            }
            core.start(refresh_folders);
            if background {
                // Fails when whoever started this is gone.
                let _printed = writeln!(io::stdout(), "{READY}");
                if let Err(error) = leave_terminal() {
                    error!("Failed to leave the terminal: {error}");
                }
            }
        })?;
        anyhow::Ok(())
    })();
    core.stop();
    config.clear_mount("pid", &json!(std::process::id()));
    result.context("Mount failed")?;
    info!("Unmounted {}", mount_point.display());
    Ok(0)
}

fn unmount(host: &Host, config: &Config, mount_point: Option<PathBuf>) -> Result<u8> {
    let active = host.active_mounts();
    let forget = |path: &Path| config.clear_mount("mount_point", &json!(path.to_string_lossy()));
    let mount_point = match mount_point {
        Some(path) => {
            // Looking into a folder that nobody serves would wait for minutes on a Mac.
            let parts = path.parent().zip(path.file_name());
            let given = parts.map(|(folder, name)| host.resolve(folder).join(name));
            given
                .filter(|given| active.contains(given))
                .unwrap_or_else(|| host.resolve(&path))
        }
        None => {
            let saved = config::text(&config.load_mount(), "mount_point").map(PathBuf::from);
            let (saved, ended): (Vec<_>, Vec<_>) =
                saved.into_iter().partition(|path| active.contains(path));
            ended.iter().for_each(|path| forget(path));
            let first = saved.first().or(active.first()).cloned();
            first.context("No active ytmusicfs mount found.")?
        }
    };
    if !active.contains(&mount_point) {
        forget(&mount_point);
        bail!("No active mount at {}", mount_point.display());
    }
    let program = host.unmount_program().context(match host.platform {
        Platform::Linux => "Missing fusermount or fusermount3 in PATH.",
        Platform::Mac => "Missing umount in PATH.",
    })?;
    let answer = host.reach(&mount_point);
    let is_dead = answer.is_err_and(|error| error.kind() == io::ErrorKind::ConnectionRefused);
    system::unmount(host.platform, &program, &mount_point, is_dead).context("Unmount failed")?;
    forget(&mount_point);
    info!("Unmounted {}", mount_point.display());
    Ok(0)
}

fn setup(host: &Host, terminal: &mut Terminal) -> Result<u8> {
    host.tools.update(&|| true, &mut |line| {
        // The download goes on when nobody reads this.
        let _printed = terminal.print(line);
    })?;
    Ok(0)
}

fn saved_or_not_set(values: &serde_json::Map<String, Value>, key: &str) -> String {
    config::text(values, key).unwrap_or_else(|| "not set".into())
}

fn status(host: &Host, config: &Config, terminal: &mut Terminal) -> Result<u8> {
    let saved = config.load();
    terminal.print(format!("Version: {VERSION}"))?;
    terminal.print(format!("Cache dir: {}", config.cache_dir.display()))?;
    terminal.print(format!("Config file: {}", config.config_file.display()))?;
    let [mount_point, browser] = [MOUNT_POINT, BROWSER].map(|key| saved_or_not_set(&saved, key));
    terminal.print(format!("Saved mount point: {mount_point}"))?;
    terminal.print(format!("Saved browser: {browser}"))?;
    let stale = config::text(&config.load_mount(), "mount_point");
    let mount = match (host.active_mount(), stale) {
        (Some(active), _) => active.display().to_string(),
        (None, Some(stale)) => {
            config.clear_mount("mount_point", &json!(stale));
            format!("none (cleared stale {stale})")
        }
        (None, None) => "none".into(),
    };
    terminal.print(format!("Active mount: {mount}"))?;
    Ok(0)
}

fn settings(
    host: &Host,
    config: &Config,
    action: ConfigAction,
    terminal: &mut Terminal,
) -> Result<u8> {
    let mut saved = config.load();
    let ConfigAction::Set { key, value } = action else {
        let [mount_point, browser] =
            [MOUNT_POINT, BROWSER].map(|key| saved_or_not_set(&saved, key));
        terminal.print(format!("mount-point: {mount_point}"))?;
        terminal.print(format!("browser: {browser}"))?;
        terminal.print(format!("config-file: {}", config.config_file.display()))?;
        return Ok(0);
    };
    let (name, key, value) = match key {
        Setting::Browser => ("browser", BROWSER, value),
        Setting::MountPoint => {
            let path = host.resolve(Path::new(&value));
            let path = path.to_string_lossy().into_owned();
            ("mount-point", MOUNT_POINT, path)
        }
    };
    saved.insert(key.into(), json!(value));
    config.save(&saved)?;
    terminal.print(format!("Saved {name}: {value}"))?;
    Ok(0)
}

/// What a mount needs, and whether it is there.
fn checks(host: &Host, config: &Config) -> [(&'static str, bool); 4] {
    let has = |program| system::which(program, &host.path).is_some();
    let mount = match host.platform {
        Platform::Linux => "fusermount",
        Platform::Mac => "macOS 27 or later",
    };
    [
        (mount, host.can_mount()),
        ("yt-dlp", has("yt-dlp")),
        ("js runtime", JS_RUNTIMES.into_iter().any(has)),
        (
            "cache dir writable",
            tempfile::tempfile_in(&config.cache_dir).is_ok(),
        ),
    ]
}

/// Everything the window shows.
fn report(host: &Host, config: &Config) -> Value {
    let saved = config.load();
    let [fusermount, ytdlp, js_runtime, cache_writable] =
        checks(host, config).map(|(_, works)| works);
    let songs = std::fs::read_dir(config.cache_dir.join("audio")).into_iter();
    let songs = songs.flatten().flatten().map(|file| file.path());
    let songs = songs.filter(|file| file.extension() == Some(OsStr::new("m4a")));
    json!({
        "version": VERSION,
        "mount_point": config::text(&saved, MOUNT_POINT),
        "default_mount_point": host.home.join("Music/ytmusic"),
        "browser": config::text(&saved, BROWSER),
        "browsers": host.browsers(),
        "browser_problem": browser_problem(host, config),
        "active_mount": host.active_mount(),
        "checks": {
            "fusermount": fusermount,
            "yt_dlp": ytdlp,
            "js_runtime": js_runtime,
            "cache_writable": cache_writable,
        },
        "fuse_install_command": system::fuse_install_command(&host.release()),
        "service": service::report(host),
        "cache": {
            "songs": songs.count(),
            "bytes": audio_sizes(&config.cache_dir).iter().sum::<u64>(),
        },
    })
}

/// What keeps `yt-dlp` from reading the browser of the next mount.
fn browser_problem(host: &Host, config: &Config) -> Option<String> {
    let browser = likely_browser(host, config).ok()?;
    host.guard(&browser)?.problem()
}

fn doctor(host: &Host, config: &Config, terminal: &mut Terminal) -> Result<u8> {
    let checks = checks(host, config);
    for (name, works) in checks {
        let result = if works { "ok" } else { "missing" };
        terminal.print(format!("{name}: {result}"))?;
    }
    let command = system::fuse_install_command(&host.release());
    if let Some(command) = command.filter(|_| !host.can_mount()) {
        terminal.print(format!("Install FUSE with: {command}"))?;
    }
    let problem = browser_problem(host, config);
    if let Some(problem) = &problem {
        terminal.print(problem)?;
    }
    let is_ready = problem.is_none() && checks.iter().all(|(_, works)| *works);
    Ok(u8::from(!is_ready))
}

fn cache(host: &Host, config: &Config, action: CacheAction, terminal: &mut Terminal) -> Result<u8> {
    let folder = &config.cache_dir;
    let (name, trigger, songs): (_, _, &[&str]) = match action {
        CacheAction::Stats => return cache_stats(folder, terminal),
        CacheAction::Clear => ("clear", Trigger::Clear, &["audio", "ranges"]),
        CacheAction::Refresh => ("refresh", Trigger::Refresh, &[]),
    };
    if let Some(active) = host.active_mount() {
        let ours = config::text(&config.load_mount(), "mount_point").map(PathBuf::from);
        let (is_ours, active) = (ours.as_ref() == Some(&active), active.display());
        if !is_ours {
            terminal.complain(format!(
                "The mount at {active} does not use the cache in {}. Give its --cache-dir, or \
                 unmount first.",
                folder.display()
            ))?;
            return Ok(1);
        }
        config::write_atomically(&folder.join(trigger.file_name()), b"")?;
        terminal.print(format!("Cache {name}: trigger sent to mount at {active}"))?;
        return Ok(0);
    }
    for trigger in [Trigger::Clear, Trigger::Refresh] {
        gone(std::fs::remove_file(folder.join(trigger.file_name())))?;
    }
    let database = Some(folder.join("cache.db")).filter(|file| file.exists());
    let store = database.and_then(|file| Some(Arc::new(store::Store::open(&file).ok()?)));
    // Emptied, because the window can have it open and would go on with a deleted file.
    let store = store.filter(|store| {
        audio::note_cut_off(folder, store);
        store.clear()
    });
    if store.is_none() {
        for name in ["cache.db", "cache.db-wal", "cache.db-shm"] {
            gone(std::fs::remove_file(folder.join(name)))?;
        }
    }
    // Fails when someone saves a song meanwhile. The others are deleted anyway.
    let deleted = songs
        .iter()
        .map(|name| gone(std::fs::remove_dir_all(folder.join(name))));
    let deleted: Vec<_> = deleted.collect();
    if let Some(store) = store {
        // Again, because the window can have looked at the audio until now.
        store.mark_cleared();
    }
    deleted.into_iter().collect::<io::Result<()>>()?;
    terminal.print(format!("Cache {name}: done in {}", folder.display()))?;
    Ok(0)
}

/// Whoever deletes something that does not exist has nothing to do.
fn gone(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

fn cache_stats(folder: &Path, terminal: &mut Terminal) -> Result<u8> {
    let database = folder.join("cache.db");
    let Ok(metadata) = std::fs::metadata(&database) else {
        terminal.print(format!("Cache database: missing ({})", database.display()))?;
        return Ok(0);
    };
    terminal.print(format!("Cache database: {}", database.display()))?;
    terminal.print(format!("Size: {} bytes", metadata.len()))?;
    for (table, rows) in store::table_sizes(&database)? {
        terminal.print(format!("{table}: {rows}"))?;
    }
    let sizes = audio_sizes(folder);
    terminal.print(format!("audio_files: {}", sizes.len()))?;
    terminal.print(format!("audio_size: {} bytes", sizes.iter().sum::<u64>()))?;
    Ok(0)
}

/// The sizes of the cached audio files.
fn audio_sizes(folder: &Path) -> Vec<u64> {
    let audio = std::fs::read_dir(folder.join("audio"));
    audio
        .into_iter()
        .flatten()
        .filter_map(|file| file.ok()?.metadata().ok())
        .filter(std::fs::Metadata::is_file)
        .map(|metadata| metadata.len())
        .collect()
}

/// The browser that was chosen earlier.
fn saved_browser(config: &Config) -> Result<String> {
    config::text(&config.load(), BROWSER)
        .context("Missing browser setting. Run: ytmusicfs config set browser brave")
}

/// The browser that was chosen, or the first one that someone has used. It is also the first one
/// in the window.
fn likely_browser(host: &Host, config: &Config) -> Result<String> {
    saved_browser(config).or_else(|error| {
        let found = host.browsers();
        let first = found.first().and_then(|browser| browser["value"].as_str());
        first.map(str::to_owned).ok_or(error)
    })
}

fn play(host: &Host, config: &Config, terminal: &mut Terminal) -> Result<u8> {
    let browser = likely_browser(host, config)?;
    let core = host.core(config, &browser)?;
    let _signals = SignalWatch::start(&core)?;
    core.update_tools();
    // Nobody has to choose the one that is used without a choice.
    let is_current = || saved_browser(config).map_or(true, |saved| saved == browser);
    player::serve(&core, &is_current, terminal.input, terminal.output);
    Ok(0)
}

fn repair(host: &Host, config: &Config, terminal: &mut Terminal) -> Result<u8> {
    let core = host.core(config, &saved_browser(config)?)?;
    let result = SignalWatch::start(&core)
        .map_err(Into::into)
        .and_then(|_signals| repair_with(&core, terminal));
    core.stop();
    result
}

fn repair_with(core: &Core, terminal: &mut Terminal) -> Result<u8> {
    core.check_browser()?;
    core.library.load_saved();
    // A mount can have changed the lists meanwhile, and must notice each change of ours.
    let current = || {
        core.library.reload();
        &core.repairer
    };
    let changed = || core.tell_mount();
    let mut plan = Plan::default();
    if !core.library.dead_likes().is_empty() {
        // Someone can have changed the likes since they were fetched.
        plan = core.repairer.plan(&core.library.current_likes()?);
    }
    for id in &plan.alive {
        current().revive(id);
        changed()?;
    }
    let (mut repaired, mut removed) = (0, 0);
    let (mut skipped, mut failed) = (plan.skipped, plan.failed);
    let changes = plan.repairs.len() + plan.dead.len();
    if changes > 0 {
        terminal.print(describe(&plan))?;
        write!(terminal.output, "Apply these account changes? [y/N] ")?;
        terminal.output.flush()?;
        let mut answer = String::new();
        terminal.input.read_line(&mut answer)?;
        if ["y", "yes"].contains(&answer.trim().to_lowercase().as_str()) {
            for repair in &plan.repairs {
                match current().apply_to_account(repair) {
                    Ok(()) => {
                        repaired += 1;
                        changed()?;
                    }
                    Err(error) => {
                        error!("Failed to repair {}: {error:#}", repair.path);
                        failed += 1;
                    }
                }
            }
            for (id, path) in &plan.dead {
                match current().remove_from_account(id, path) {
                    Ok(()) => {
                        removed += 1;
                        changed()?;
                    }
                    Err(error) => {
                        error!("Failed to remove {path}: {error:#}");
                        failed += 1;
                    }
                }
            }
        } else {
            skipped += changes;
            terminal.print("Repair cancelled. No account changes applied.")?;
        }
    }
    let checked = plan.checked;
    let removals = format!("removed {removed}, skipped {skipped}, failed {failed}");
    let result = format!("checked {checked}, repaired {repaired}, {removals}");
    terminal.print(format!("Liked songs repair: {result}"))?;
    Ok(u8::from(failed > 0))
}

fn describe(plan: &Plan) -> String {
    let mut lines = Vec::new();
    if !plan.repairs.is_empty() {
        lines.push("Planned liked-song account changes:".to_owned());
    }
    for repair in &plan.repairs {
        lines.push(format!("- {}", repair.old_title));
        lines.push(format!("  unlike: {}", repair.old_id));
        lines.push(format!(
            "  like:   {} ({})",
            repair.song.id, repair.song.title
        ));
    }
    if !plan.dead.is_empty() {
        lines.push("Planned removals (no replacement found):".to_owned());
    }
    for (id, path) in &plan.dead {
        lines.push(format!("- {path}"));
        lines.push(format!("  unlike: {id}"));
    }
    lines.join("\n")
}

fn logs(file: &Path, tail: u32, only_path: bool, terminal: &mut Terminal) -> Result<u8> {
    let Ok(text) = std::fs::read(file) else {
        terminal.complain(format!("No log file found at {}", file.display()))?;
        return Ok(1);
    };
    if only_path {
        terminal.print(file.display())?;
        return Ok(0);
    }
    let text = String::from_utf8_lossy(&text);
    let mut lines: Vec<_> = text.lines().rev().take(usize::try_from(tail)?).collect();
    lines.reverse();
    for line in lines {
        terminal.print(line)?;
    }
    Ok(0)
}

fn service(host: &Host, action: ServiceAction, terminal: &mut Terminal) -> Result<u8> {
    let action = match action {
        ServiceAction::Install => {
            let saved = Config::new(&host.home, None)?.load();
            if [MOUNT_POINT, BROWSER]
                .map(|key| config::text(&saved, key))
                .contains(&None)
            {
                terminal.complain(format!("Missing saved mount settings. Run: {MOUNT_HINT}"))?;
                return Ok(1);
            }
            return service::install(host, terminal);
        }
        ServiceAction::Uninstall => return service::uninstall(host, terminal),
        ServiceAction::Start => Action::Start,
        ServiceAction::Stop => Action::Stop,
        ServiceAction::Restart => Action::Restart,
        ServiceAction::Status => Action::Status,
    };
    service::control(host, action, terminal)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::fs::tests::quick;
    use crate::tools::tests::sha256;
    use fake_youtube::{Answer, READ_ONLY, YouTube, eventually, playlist, search};
    use std::os::unix::net::{UnixListener, UnixStream};
    use tempfile::TempDir;

    struct Computer {
        youtube: YouTube,
        home: TempDir,
        host: Host,
    }

    /// What a command returned, printed, and printed as errors.
    type Outcome = (std::result::Result<u8, String>, String, String);

    fn answer(host: &Host, line: &str, input: &str) -> Outcome {
        let arguments: Vec<_> = std::iter::once("ytmusicfs")
            .chain(line.split_whitespace())
            .map(OsString::from)
            .collect();
        let (mut output, mut errors) = (Vec::new(), Vec::new());
        let mut terminal = Terminal {
            input: &mut input.as_bytes(),
            output: &mut output,
            errors: &mut errors,
        };
        let command = Cli::try_parse_from(&arguments).unwrap().command;
        let result = command.run(&arguments, host, &mut terminal);
        (
            result.map_err(|error| format!("{error:#}")),
            String::from_utf8(output).unwrap(),
            String::from_utf8(errors).unwrap(),
        )
    }

    impl Computer {
        fn new() -> Self {
            let youtube = YouTube::new();
            let home = tempfile::tempdir().unwrap();
            let host = Host {
                home: home.path().to_owned(),
                current_dir: home.path().to_owned(),
                path: youtube.programs().into(),
                platform: Platform::Linux,
                mounts: home.path().join("mountinfo"),
                release: home.path().join("os-release"),
                origin: youtube.origin.clone(),
                museum: youtube.origin.clone(),
                program: "/apps/ytmusicfs".into(),
                tools: Tools::new(home.path(), &youtube.origin),
                timing: quick(),
                privacy: Privacy {
                    has_app: |app| app == "com.brave.Browser",
                    refuses: |folder| folder.join("refused").exists(),
                    in_terminal: false,
                },
            };
            Self {
                youtube,
                home,
                host,
            }
        }

        /// A Mac with this version, and a mount table that is empty.
        fn mac(version: &str) -> Self {
            let mut computer = Self::new();
            computer.host.platform = Platform::Mac;
            computer.host.mounts = computer.path("mount");
            computer.set_mac_mounts("");
            computer.host.release = computer.path("SystemVersion.plist");
            computer.write(
                "SystemVersion.plist",
                &format!("\t<key>ProductVersion</key>\n\t<string>{version}</string>\n"),
            );
            computer
        }

        fn set_mac_mounts(&self, table: &str) {
            let script = format!("cat <<'END'\n/dev/disk1 on / (apfs, local)\n{table}END");
            fake_youtube::write_program(&self.host.mounts, &script);
        }

        fn answer(&self, line: &str, input: &str) -> Outcome {
            answer(&self.host, line, input)
        }

        fn run(&self, line: &str) -> Outcome {
            self.answer(line, "")
        }

        /// Runs a command that prints something and works.
        fn print(&self, line: &str) -> String {
            let (code, output, errors) = self.run(line);
            assert_eq!((code, errors), (Ok(0), String::new()), "{line}");
            output
        }

        /// Runs a command that fails. A mount that works instead would never end.
        fn error(&self, line: &str) -> String {
            let (host, words) = (self.host.clone(), line.to_owned());
            let (sender, outcome) = std::sync::mpsc::channel();
            std::thread::spawn(move || sender.send(answer(&host, &words, "")));
            let outcome = outcome.recv_timeout(Duration::from_secs(30));
            let (result, output, _) = outcome.expect(line);
            assert_eq!(output, "");
            result.unwrap_err()
        }

        fn path(&self, path: &str) -> PathBuf {
            self.home.path().join(path)
        }

        fn display(&self, path: &str) -> String {
            self.path(path).display().to_string()
        }

        fn write(&self, path: &str, text: &str) {
            let path = self.path(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }

        /// Pretends that there is a mount.
        fn set_mounted(&self, path: &str) {
            let line = format!(
                "90 30 0:70 / {} ro,nosuid shared:1 - fuse ytmusicfs ro\n",
                self.display(path)
            );
            self.write("mountinfo", &line);
            let mount = json!({"mount_point": self.path(path)}).to_string();
            self.write(".cache/ytmusicfs/mount.json", &mount);
        }

        fn config(&self) -> Config {
            Config::new(self.home.path(), None).unwrap()
        }
    }

    /// Runs the whole command, as a user would, and returns its code and both texts.
    fn whole(arguments: &[&str]) -> (u8, String, String) {
        whole_on(&Computer::new(), arguments)
    }

    fn whole_on(computer: &Computer, arguments: &[&str]) -> (u8, String, String) {
        let arguments = arguments.iter().map(OsString::from).collect();
        let (mut output, mut errors) = (Vec::new(), Vec::new());
        let mut terminal = Terminal {
            input: &mut io::empty(),
            output: &mut output,
            errors: &mut errors,
        };
        let code = run(arguments, &computer.host, &mut terminal);
        let text = |bytes| String::from_utf8(bytes).unwrap();
        (code, text(output), text(errors))
    }

    #[test]
    fn the_command_line_is_valid() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }

    #[test]
    fn help_and_version_go_to_the_output_and_mistakes_to_the_errors() {
        let version = format!("YTMusicFS {VERSION}\n");
        for option in ["-v", "--version"] {
            let result = whole(&["ytmusicfs", option]);
            assert_eq!(result, (0, version.clone(), String::new()));
        }
        let (code, output, errors) = whole(&["ytmusicfs", "--help"]);
        assert_eq!((code, errors.as_str()), (0, ""));
        for command in [
            "mount", "unmount", "status", "config", "doctor", "repair", "cache", "logs", "service",
        ] {
            assert!(output.contains(&format!("\n  {command} ")), "{command}");
        }
        assert!(!output.contains("background-child"));
        for mistake in [
            ["config", "set", "browser"].as_slice(),
            &["config", "set", "color", "red"],
            &["logs", "--tail", "0"],
            &["cache"],
            &["nonsense"],
        ] {
            let arguments = [&["ytmusicfs"], mistake].concat();
            let (code, output, errors) = whole(&arguments);
            assert_eq!((code, output.as_str()), (2, ""), "{mistake:?}");
            assert!(
                errors.contains("--help") || errors.contains("Usage:"),
                "{errors}"
            );
        }
    }

    #[test]
    fn a_failed_command_ends_with_1() {
        let (code, output, errors) = whole(&["ytmusicfs", "unmount"]);
        assert_eq!((code, output.as_str(), errors.as_str()), (1, "", ""));
        assert_eq!(whole(&["ytmusicfs", "doctor"]).0, 1);
        assert_eq!(whole(&["ytmusicfs", "status"]).0, 0);
        let (code, _, errors) = whole(&["ytmusicfs", "service", "start"]);
        assert_eq!((code, errors.as_str()), (1, "Missing systemctl in PATH.\n"));
    }

    #[test]
    fn a_command_that_cannot_log_does_not_run() {
        let computer = Computer::new();
        computer.write(".cache", "a file where a folder should be");
        let (code, output, errors) = whole_on(&computer, &["ytmusicfs", "status"]);
        assert_eq!((code, output.as_str()), (1, ""));
        assert!(errors.starts_with("Failed to open the log: "), "{errors}");
        // `logs` does not write there.
        let (code, _, errors) = whole_on(&computer, &["ytmusicfs", "logs"]);
        assert_eq!(code, 1);
        assert!(errors.starts_with("No log file found at"));
    }

    #[test]
    fn options_work_before_and_after_a_nested_command() {
        let computer = Computer::new();
        let expected = "Cache database: missing (";
        for line in [
            "cache --cache-dir other stats",
            "cache stats -c other --debug",
            "cache stats --cache other",
        ] {
            let output = computer.print(line);
            assert!(output.starts_with(expected), "{output}");
            assert!(
                output.contains(&computer.display("other/cache.db")),
                "{output}"
            );
        }
    }

    #[test]
    fn settings_are_shown_and_changed() {
        let computer = Computer::new();
        let file = computer.display(".config/ytmusicfs/config.json");
        assert_eq!(
            computer.print("config show"),
            format!("mount-point: not set\nbrowser: not set\nconfig-file: {file}\n")
        );
        assert_eq!(
            computer.print("config set browser firefox"),
            "Saved browser: firefox\n"
        );
        let music = computer.display("music");
        for value in ["music", "~/music"] {
            assert_eq!(
                computer.print(&format!("config set mount-point {value}")),
                format!("Saved mount-point: {music}\n")
            );
        }
        assert_eq!(
            computer.print("config show"),
            format!("mount-point: {music}\nbrowser: firefox\nconfig-file: {file}\n")
        );
    }

    #[test]
    fn status_shows_settings_and_the_mount() {
        let computer = Computer::new();
        let cache = computer.display(".cache/ytmusicfs");
        let file = computer.display(".config/ytmusicfs/config.json");
        let start = format!("Version: {VERSION}\nCache dir: {cache}\nConfig file: {file}\n");
        assert_eq!(
            computer.print("status"),
            format!(
                "{start}Saved mount point: not set\nSaved browser: not set\nActive mount: none\n"
            )
        );
        computer.print("config set browser brave");
        computer.print("config set mount-point /music");
        let config = computer.config();
        config.save_mount(Path::new("/old"), "brave").unwrap();
        let start = format!("{start}Saved mount point: /music\nSaved browser: brave\n");
        assert_eq!(
            computer.print("status"),
            format!("{start}Active mount: none (cleared stale /old)\n")
        );
        assert_eq!(
            computer.print("status"),
            format!("{start}Active mount: none\n")
        );
        config.save_mount(Path::new("/old"), "brave").unwrap();
        computer.set_mounted("music");
        let music = computer.display("music");
        let expected = format!("{start}Active mount: {music}\n");
        assert_eq!(computer.print("status"), expected);
        assert!(!config.load_mount().is_empty());
    }

    #[test]
    fn the_player_answers_the_window() {
        let computer = Computer::new();
        let missing = "Missing browser setting. Run: ytmusicfs config set browser brave";
        assert_eq!(computer.error("player"), missing);
        // Without a choice it is the first one that someone has used.
        let browser = || likely_browser(&computer.host, &computer.config()).unwrap();
        computer.write(".config/BraveSoftware/Brave-Browser/Local State", "{}");
        assert_eq!(browser(), "brave");
        computer.write(".mozilla/firefox/profiles.ini", "");
        assert_eq!(browser(), "firefox");
        computer.print("config set browser brave");
        assert_eq!(browser(), "brave");

        let request = json!({"id": 7, "do": "read", "file": 1, "offset": 0, "size": 1});
        let (code, output, _) = computer.answer("player", &format!("{request}\n"));
        assert_eq!(code, Ok(0));
        let answer: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(answer, json!({"id": 7, "error": "This song is not open"}));
    }

    /// Someone can choose another browser while the player runs.
    #[test]
    fn the_player_only_works_for_the_browser_that_is_chosen() {
        let computer = Computer::new();
        computer.write(".config/BraveSoftware/Brave-Browser/Local State", "{}");
        let (input, mut requests) = io::pipe().unwrap();
        let (answers, mut output) = io::pipe().unwrap();
        let (host, config) = (computer.host.clone(), computer.config());
        let player = std::thread::spawn(move || {
            let mut terminal = Terminal {
                input: &mut io::BufReader::new(input),
                output: &mut output,
                errors: &mut io::sink(),
            };
            play(&host, &config, &mut terminal)
        });
        let mut answers = io::BufReader::new(answers).lines();
        let mut ask = || {
            writeln!(requests, r#"{{"id": 1, "do": "browser"}}"#).unwrap();
            let answer = answers.next().unwrap().unwrap();
            serde_json::from_str::<Value>(&answer).unwrap()
        };
        assert_eq!(ask()["ok"], "brave");
        // That is the one that is used without a choice.
        computer.print("config set browser brave");
        assert_eq!(ask()["ok"], "brave");
        computer.print("config set browser firefox");
        assert_eq!(ask()["error"], player::CHANGED);
        drop(requests);
        assert_eq!(player.join().unwrap().unwrap(), 0);
    }

    #[test]
    fn mount_explains_what_is_missing() {
        let computer = Computer::new();
        let hint = "Missing mount settings. Run: ytmusicfs mount --mount-point ~/Music/ytmusic \
                    --browser brave";
        assert_eq!(computer.error("mount -f"), hint);
        assert_eq!(computer.error("mount -f -b brave"), hint);
        assert_eq!(computer.error("mount -f -m music"), hint);

        computer.set_mounted("other");
        let other = computer.display("other");
        assert_eq!(
            computer.error("mount -f -m music -b brave"),
            format!("YTMusicFS is already mounted at {other}. Run: ytmusicfs unmount")
        );
        // Nothing was created for a mount that cannot work.
        assert!(!computer.path("music").exists());

        std::fs::remove_file(computer.path("mountinfo")).unwrap();
        computer.write("file", "");
        let error = computer.error("mount -f -m file/music -b brave");
        let music = computer.display("file/music");
        assert!(
            error.starts_with(&format!("Failed to create {music}: ")),
            "{error}"
        );
        std::fs::remove_file(computer.youtube.ytdlp()).unwrap();
        let error = computer.error("mount -f -m music -b brave");
        assert_eq!(error, "Missing yt-dlp in PATH. Run: ytmusicfs setup");
    }

    #[test]
    fn a_mount_that_fails_changes_no_settings() {
        let computer = Computer::new();
        computer.print("config set mount-point music");
        computer.print("config set browser firefox");
        let before = computer.print("config show");
        computer.youtube.set_cookies(None);
        let error = computer.error("mount -f -m other -b brave");
        assert_eq!(
            error,
            "Mount failed: Failed to read cookies from brave: You must provide at least one URL."
        );
        let error = computer.error("mount -f");
        assert!(error.contains("cookies from firefox"), "{error}");
        assert_eq!(computer.print("config show"), before);
        assert!(computer.config().load_mount().is_empty());
    }

    #[test]
    fn a_mount_replaces_a_copy_of_yt_dlp_that_is_too_old() {
        let mut computer = Computer::new();
        computer.host.path = computer.host.tools.path();
        let copy = computer.path(".local/share/ytmusicfs/bin/yt-dlp");
        let fails = |computer: &Computer| computer.error("mount -f -m music -b brave");
        let install_old = || {
            std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
            fake_youtube::write_program(&copy, "echo ERROR: too old >&2; exit 1");
        };
        install_old();
        let old = "Mount failed: Failed to read cookies from brave: too old";
        // Without a connection. The first problem is the one to tell.
        assert_eq!(fails(&computer), old);
        tools::tests::publish_both(&computer.youtube);
        assert_ne!(fails(&computer), old);
        assert!(copy.is_symlink());
        // It was just updated, so another download would not help.
        install_old();
        assert_eq!(fails(&computer), old);
        // The user's own copy is not ours to update.
        std::fs::remove_dir_all(copy.parent().unwrap()).unwrap();
        computer.youtube.set_cookies(None);
        computer.host.path = computer.youtube.programs().into();
        assert!(fails(&computer).starts_with("Mount failed: Failed to read cookies"));
        assert!(!copy.exists());
    }

    #[test]
    fn a_mistake_does_not_forget_the_mount() {
        let computer = Computer::new();
        computer.set_mounted("music");
        let saved = computer.config().load_mount();
        assert!(
            computer
                .error("unmount -m typo")
                .starts_with("No active mount at ")
        );
        assert_eq!(computer.config().load_mount(), saved);
        // Another one ended without saying so.
        computer.write("mountinfo", "");
        assert!(
            computer
                .error("unmount -m music")
                .starts_with("No active mount at ")
        );
        assert!(computer.config().load_mount().is_empty());
    }

    #[test]
    fn unmount_finds_the_mount() {
        let computer = Computer::new();
        let config = computer.config();
        let save = |path: &str| config.save_mount(&computer.path(path), "brave").unwrap();
        save("old");
        assert_eq!(
            computer.error("unmount"),
            "No active ytmusicfs mount found."
        );
        assert!(config.load_mount().is_empty());

        computer.set_mounted("music");
        save("old");
        let other = computer.display("other");
        assert_eq!(
            computer.error("unmount -m other"),
            format!("No active mount at {other}")
        );
        assert!(!config.load_mount().is_empty());

        assert_eq!(
            computer.error("unmount"),
            "Missing fusermount or fusermount3 in PATH."
        );
        assert!(config.load_mount().is_empty());
        computer.youtube.add_program("fusermount3");
        let music = computer.display("music");
        for line in [
            "unmount",
            "unmount -m music",
            "unmount --mount-point ~/music",
        ] {
            save("music");
            assert_eq!(computer.print(line), "");
            let calls = computer.youtube.calls();
            assert_eq!(calls.last().unwrap(), &format!("fusermount3 -u {music}"));
            assert!(config.load_mount().is_empty());
        }
        assert_eq!(computer.youtube.calls().len(), 3);

        save("music");
        computer
            .youtube
            .fail_program("fusermount3", "Device or resource busy");
        assert_eq!(
            computer.error("unmount"),
            "Unmount failed: Device or resource busy"
        );
        assert!(!config.load_mount().is_empty());
    }

    #[test]
    fn unmount_prefers_the_mount_of_this_cache_folder() {
        let computer = Computer::new();
        computer.youtube.add_program("fusermount3");
        let line = |path: &str| {
            let path = computer.display(path);
            format!("90 30 0:70 / {path} ro shared:1 - fuse ytmusicfs ro\n")
        };
        computer.write("mountinfo", &(line("first") + &line("second")));
        let config = computer.config();
        config
            .save_mount(&computer.path("second"), "brave")
            .unwrap();
        computer.print("unmount");
        computer.print("unmount");
        let calls = computer.youtube.calls();
        assert!(calls[0].ends_with("/second") && calls[1].ends_with("/first"));
    }

    #[test]
    fn doctor_checks_programs_and_the_cache() {
        let computer = Computer::new();
        let (code, output, _) = computer.run("doctor");
        assert_eq!(code, Ok(1));
        assert_eq!(
            output,
            "fusermount: missing\nyt-dlp: ok\njs runtime: missing\ncache dir writable: ok\n"
        );
        computer.write("os-release", "ID=fedora\n");
        let (_, output, _) = computer.run("doctor");
        assert!(output.ends_with("ok\nInstall FUSE with: sudo dnf install fuse3\n"));
        computer.youtube.add_program("fusermount");
        computer.youtube.add_program("bun");
        assert_eq!(
            computer.print("doctor"),
            "fusermount: ok\nyt-dlp: ok\njs runtime: ok\ncache dir writable: ok\n"
        );
        std::fs::remove_file(computer.youtube.ytdlp()).unwrap();
        let (code, output, _) = computer.run("doctor");
        assert_eq!(code, Ok(1));
        assert!(output.contains("yt-dlp: missing\n"));
    }

    #[test]
    fn a_cache_folder_that_is_read_only_is_reported() {
        let computer = Computer::new();
        let (code, output, _) = computer.run(&format!("doctor -c {READ_ONLY}"));
        assert_eq!(code, Ok(1));
        assert!(output.contains("cache dir writable: missing\n"), "{output}");
        let error = computer.error(&format!("status -c {READ_ONLY}/no"));
        assert!(error.starts_with("Failed to create the config folders: "));
    }

    #[test]
    fn cache_stats_count_everything() {
        let computer = Computer::new();
        let database = computer.display(".cache/ytmusicfs/cache.db");
        assert_eq!(
            computer.print("cache stats"),
            format!("Cache database: missing ({database})\n")
        );
        let store = store::Store::open(Path::new(&database)).unwrap();
        store.set("a", 1);
        store.set("b", 2);
        let size = std::fs::metadata(&database).unwrap().len();
        let start = format!("Cache database: {database}\nSize: {size} bytes\ncache_entries: 2\n");
        assert_eq!(
            computer.print("cache stats"),
            format!("{start}audio_files: 0\naudio_size: 0 bytes\n")
        );
        computer.write(".cache/ytmusicfs/audio/a.m4a", "12345");
        computer.write(".cache/ytmusicfs/audio/a.status", "123");
        computer.write(".cache/ytmusicfs/audio/folder/x", "123");
        assert_eq!(
            computer.print("cache stats"),
            format!("{start}audio_files: 2\naudio_size: 8 bytes\n")
        );
    }

    #[test]
    fn a_cache_without_a_mount_is_deleted_right_away() {
        let computer = Computer::new();
        let fill = || {
            for name in [
                "cache.db",
                "cache.db-wal",
                "cache.db-shm",
                ".clear_trigger",
                ".refresh_trigger",
                "audio/a.m4a",
                "ranges/141/a/0-1.part",
                "mount.json",
            ] {
                let text = "not a database file, just text";
                computer.write(&format!(".cache/ytmusicfs/{name}"), text);
            }
        };
        let left = || {
            let folder = std::fs::read_dir(computer.path(".cache/ytmusicfs")).unwrap();
            let names = folder.map(|entry| entry.unwrap().file_name().into_string().unwrap());
            let mut names: Vec<_> = names.collect();
            names.sort();
            names
        };
        let folder = computer.display(".cache/ytmusicfs");
        fill();
        assert_eq!(
            computer.print("cache refresh"),
            format!("Cache refresh: done in {folder}\n")
        );
        assert_eq!(left(), ["audio", "mount.json", "ranges"]);
        fill();
        for _ in 0..2 {
            assert_eq!(
                computer.print("cache clear"),
                format!("Cache clear: done in {folder}\n")
            );
            assert_eq!(left(), ["mount.json"]);
        }
        std::fs::create_dir(computer.path(".cache/ytmusicfs/cache.db")).unwrap();
        assert!(computer.run("cache clear").0.is_err());
    }

    #[test]
    fn a_window_notices_that_its_cache_was_deleted() {
        for command in ["cache refresh", "cache clear"] {
            let computer = Computer::new();
            computer.write(".cache/ytmusicfs/audio/a.m4a", "x");
            let database = computer.path(".cache/ytmusicfs/cache.db");
            let window = store::Store::open(&database).unwrap();
            window.set("old", 1);
            let before = window.cleared();
            std::thread::sleep(std::time::Duration::from_millis(2));
            computer.print(command);
            assert!(window.cleared() > before);
            assert_eq!(window.get("old"), None);
            window.set("new", 2);
            let later = store::Store::open(&database).unwrap();
            assert_eq!(later.get("new").unwrap().value, 2);
            let has_audio = computer.path(".cache/ytmusicfs/audio").exists();
            assert_eq!(has_audio, command == "cache refresh");
        }
    }

    #[test]
    fn a_window_looks_again_once_all_audio_is_deleted() {
        let computer = Computer::new();
        for number in 0..3000 {
            computer.write(&format!(".cache/ytmusicfs/audio/{number}.m4a"), "x");
        }
        let window = store::Store::open(&computer.path(".cache/ytmusicfs/cache.db")).unwrap();
        let audio = computer.path(".cache/ytmusicfs/audio");
        window.cleared();
        let last = std::thread::scope(|scope| {
            let cleared = scope.spawn(|| computer.print("cache clear"));
            let mut last = 0.;
            while !cleared.is_finished() {
                let cleared = window.cleared();
                if audio.exists() {
                    last = cleared;
                }
            }
            last
        });
        assert!(window.cleared() > last);
    }

    #[test]
    fn audio_that_cannot_be_deleted_does_not_keep_the_rest() {
        let computer = Computer::new();
        computer.write(".cache/ytmusicfs/audio", "a file where a folder should be");
        let store = store::Store::open(&computer.path(".cache/ytmusicfs/cache.db")).unwrap();
        store.set("old", 1);
        computer.write(".cache/ytmusicfs/ranges/141/a/0-1.part", "x");
        assert!(computer.run("cache clear").0.is_err());
        assert!(!computer.path(".cache/ytmusicfs/ranges").exists());
        assert_eq!(store.get("old"), None);
    }

    #[test]
    fn a_refresh_notes_which_songs_have_no_end() {
        let computer = Computer::new();
        computer.write(".cache/ytmusicfs/audio/a.m4a", "x");
        computer.write(".cache/ytmusicfs/audio/a.status", "complete:141");
        let store = store::Store::open(&computer.path(".cache/ytmusicfs/cache.db")).unwrap();
        store.set("filesize:a", 5);
        computer.print("cache refresh");
        let status = std::fs::read_to_string(computer.path(".cache/ytmusicfs/audio/a.status"));
        assert_eq!(status.unwrap(), "downloading:141");
    }

    #[test]
    fn a_mount_clears_its_own_cache() {
        let computer = Computer::new();
        computer.set_mounted("music");
        computer.write(".cache/ytmusicfs/cache.db", "x");
        let music = computer.display("music");
        for (name, trigger) in [("clear", Trigger::Clear), ("refresh", Trigger::Refresh)] {
            assert_eq!(
                computer.print(&format!("cache {name}")),
                format!("Cache {name}: trigger sent to mount at {music}\n")
            );
            let file = computer.path(".cache/ytmusicfs").join(trigger.file_name());
            std::fs::remove_file(file).unwrap();
        }
        assert!(computer.path(".cache/ytmusicfs/cache.db").exists());
    }

    #[test]
    fn a_mount_does_not_clear_another_cache() {
        let computer = Computer::new();
        computer.set_mounted("music");
        computer.write("other/cache.db", "x");
        let (code, output, errors) = computer.run("cache clear --cache-dir other");
        assert_eq!((code, output.as_str()), (Ok(1), ""));
        let (music, other) = (computer.display("music"), computer.display("other"));
        let start = format!("The mount at {music} does not use the cache in {other}. ");
        assert!(errors.starts_with(&start), "{errors}");
        assert!(computer.path("other/cache.db").exists());
        assert!(!computer.path("other/.clear_trigger").exists());
    }

    /// A liked song that can be replaced, one that cannot, and one that fails.
    fn dead_songs() -> Computer {
        let computer = Computer::new();
        let youtube = &computer.youtube;
        computer.print("config set browser brave");
        let songs = [
            ("dead1", "One", "Artist", 61),
            ("dead2", "Two", "Artist", 62),
            ("fine", "Three", "Artist", 63),
        ];
        youtube.set_playlist("LM", &songs);
        let core = computer.host.core(&computer.config(), "brave").unwrap();
        let liked = crate::library::Folder::liked_songs();
        core.library.listing(&liked).unwrap();
        for (id, name) in [("dead1", "One"), ("dead2", "Two")] {
            let path = format!("/liked_songs/Artist - {name}.m4a");
            core.library.mark_unavailable(id, &path, "gone");
        }
        core.library.mark_no_replacement("dead2", "");
        core.stop();
        youtube.set_track("new1", "141", b"");
        let found = Answer::Json(search(&[("new1", "One", "Artist", 61)]));
        let nothing = Answer::Json(search(&[]));
        youtube.set_answers("search", vec![found, nothing]);
        for key in ["like/like", "like/removelike"] {
            youtube.set_answers(key, vec![Answer::Json(json!({}))]);
        }
        computer
    }

    const PLAN: &str = "Planned liked-song account changes:\n\
                        - One\n  unlike: dead1\n  like:   new1 (One)\n\
                        Planned removals (no replacement found):\n\
                        - /liked_songs/Artist - Two.m4a\n  unlike: dead2\n\
                        Apply these account changes? [y/N] ";

    fn liked(computer: &Computer) -> Vec<String> {
        let core = computer.host.core(&computer.config(), "brave").unwrap();
        let listing = core.library.peek("/liked_songs").unwrap();
        listing
            .tracks
            .iter()
            .map(|track| track.id.clone())
            .collect()
    }

    #[test]
    fn repair_changes_the_account_after_a_yes() {
        for answer in ["y\n", " YES \n"] {
            let computer = dead_songs();
            let (code, output, errors) = computer.answer("repair", answer);
            assert_eq!((code, errors), (Ok(0), String::new()));
            let result =
                "Liked songs repair: checked 2, repaired 1, removed 1, skipped 0, failed 0\n";
            assert_eq!(output, format!("{PLAN}{result}"));
            assert_eq!(liked(&computer), ["new1", "fine"]);
            assert_eq!(computer.youtube.requests("like/like").len(), 1);
            assert_eq!(computer.youtube.requests("like/removelike").len(), 2);
            let trigger = Trigger::Repair.file_name();
            assert!(computer.path(".cache/ytmusicfs").join(trigger).exists());
        }
    }

    /// Changes something while the user thinks.
    struct Meanwhile<'a>(Option<&'a dyn Fn()>);

    impl io::Read for Meanwhile<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let Some(change) = self.0.take() else {
                return Ok(0);
            };
            change();
            buffer[..2].copy_from_slice(b"y\n");
            Ok(2)
        }
    }

    #[test]
    fn repair_keeps_what_the_mount_changed_meanwhile() {
        let computer = dead_songs();
        let youtube = &computer.youtube;
        youtube.set_library(&[("PL1", "Mix")], &[]);
        youtube.set_playlist("PL1", &[("dead1", "One", "Artist", 61)]);
        let mount = computer.host.core(&computer.config(), "brave").unwrap();
        mount.load().unwrap();
        let folders = mount.library.folders();
        mount.library.listing(&folders[1]).unwrap();
        let trigger = computer
            .path(".cache/ytmusicfs")
            .join(Trigger::Repair.file_name());
        let refresh = || {
            assert!(!trigger.exists());
            let songs = [
                ("brandnew", "New", "Artist", 60),
                ("dead1", "One", "Artist", 61),
                ("dead2", "Two", "Artist", 62),
                ("fine", "Three", "Artist", 63),
            ];
            youtube.set_playlist("LM", &songs);
            mount.library.refresh(&folders[0]).unwrap();
        };
        let mut terminal = Terminal {
            input: &mut io::BufReader::new(Meanwhile(Some(&refresh))),
            output: &mut Vec::new(),
            errors: &mut Vec::new(),
        };
        let code = repair(&computer.host, &computer.config(), &mut terminal).unwrap();
        assert_eq!(code, 0);
        assert_eq!(liked(&computer), ["brandnew", "new1", "fine"]);
        assert!(trigger.exists());
        // The playlist has the dead track too, and YouTube goes on listing it there.
        mount.library.reload();
        let playing = |tracks: &crate::library::Listing| tracks.tracks[0].id.clone();
        let saved = mount.library.peek("/playlists/Mix").unwrap();
        assert_eq!(playing(&saved), "new1");
        let fetched = mount.library.refresh(&folders[1]).unwrap();
        assert_eq!(playing(&fetched), "new1");
        assert_eq!(mount.library.dead_likes(), []);
        mount.stop();
    }

    #[test]
    fn repair_asks_for_the_current_likes_first() {
        let computer = dead_songs();
        let youtube = &computer.youtube;
        // One of the likes was removed on another device.
        let songs = [
            ("dead2", "Two", "Artist", 62),
            ("fine", "Three", "Artist", 63),
        ];
        youtube.set_playlist("LM", &songs);
        youtube.set_answers("search", vec![Answer::Json(search(&[]))]);
        let (code, output, _) = computer.answer("repair", "y\n");
        assert_eq!(code, Ok(0));
        assert!(
            output.contains("checked 1, repaired 0, removed 1,"),
            "{output}"
        );
        let targets = youtube.requests("like/removelike").into_iter();
        let targets: Vec<_> = targets
            .map(|request| request.body["target"].clone())
            .collect();
        assert_eq!(targets, [json!({"videoId": "dead2"})]);

        // An answer without a song does not say that the account still likes it.
        let computer = dead_songs();
        let youtube = &computer.youtube;
        for songs in [&songs[1..], &[]] {
            youtube.set_ytdlp("LM", &[playlist(songs, 3)]);
            let output = computer.print("repair");
            let result =
                "Liked songs repair: checked 2, repaired 0, removed 0, skipped 2, failed 0\n";
            assert_eq!(output, result);
        }
        assert!(youtube.requests("search").is_empty());

        // Without them, nothing is safe to change.
        let computer = dead_songs();
        computer.youtube.set_ytdlp("LM", &["ERROR: no".into()]);
        assert_eq!(computer.error("repair"), "no");
        assert!(computer.youtube.requests("search").is_empty());
    }

    #[test]
    fn a_mount_notices_that_a_song_plays_again() {
        let computer = dead_songs();
        computer.youtube.set_track("dead1", "141", b"");
        computer.youtube.set_track("dead2", "141", b"");
        let mount = computer.host.core(&computer.config(), "brave").unwrap();
        mount.library.load_saved();
        assert!(mount.library.unavailable("dead1").is_some());
        let output = computer.print("repair");
        let result = "Liked songs repair: checked 2, repaired 0, removed 0, skipped 2, failed 0\n";
        assert_eq!(output, result);
        let trigger = Trigger::Repair.file_name();
        assert!(computer.path(".cache/ytmusicfs").join(trigger).exists());
        mount.library.reload();
        assert!(mount.library.unavailable("dead1").is_none());
        mount.stop();
    }

    #[test]
    fn repair_changes_nothing_without_a_yes() {
        for answer in ["", "\n", "n\n", "yep\n"] {
            let computer = dead_songs();
            let (code, output, _) = computer.answer("repair", answer);
            assert_eq!(code, Ok(0));
            let result = "Repair cancelled. No account changes applied.\n\
                 Liked songs repair: checked 2, repaired 0, removed 0, skipped 2, failed 0\n";
            assert_eq!(output, format!("{PLAN}{result}"));
            assert_eq!(liked(&computer), ["dead1", "dead2", "fine"]);
            assert!(computer.youtube.requests("like/like").is_empty());
            assert!(computer.youtube.requests("like/removelike").is_empty());
            let trigger = Trigger::Repair.file_name();
            assert!(!computer.path(".cache/ytmusicfs").join(trigger).exists());
        }
    }

    #[test]
    fn repair_goes_on_after_a_failure() {
        let computer = dead_songs();
        let refused = Answer::Error(400, String::new());
        computer
            .youtube
            .set_answers("like/like", vec![refused.clone()]);
        let (code, output, _) = computer.answer("repair", "y\n");
        assert_eq!(code, Ok(1));
        assert!(
            output.ends_with("repaired 0, removed 1, skipped 0, failed 1\n"),
            "{output}"
        );
        assert_eq!(liked(&computer), ["dead1", "fine"]);

        let computer = dead_songs();
        computer
            .youtube
            .set_answers("like/removelike", vec![refused]);
        let (code, output, _) = computer.answer("repair", "y\n");
        assert_eq!(code, Ok(1));
        assert!(
            output.ends_with("repaired 0, removed 0, skipped 0, failed 2\n"),
            "{output}"
        );
    }

    #[test]
    fn a_plan_only_mentions_what_it_has() {
        let song = crate::api::Song {
            id: "new".into(),
            title: "New".into(),
            artists: Vec::new(),
            duration: None,
        };
        let repair = crate::repair::Repair {
            old_id: "old".into(),
            path: "/old".into(),
            old_title: "Old".into(),
            song,
            dead_song: None,
        };
        let repairs = Plan {
            repairs: vec![repair],
            ..Plan::default()
        };
        assert_eq!(
            describe(&repairs),
            "Planned liked-song account changes:\n- Old\n  unlike: old\n  like:   new (New)"
        );
        let dead = Plan {
            dead: vec![("old".into(), "/old".into())],
            ..Plan::default()
        };
        assert_eq!(
            describe(&dead),
            "Planned removals (no replacement found):\n- /old\n  unlike: old"
        );
    }

    #[test]
    fn repair_asks_only_when_there_is_something_to_change() {
        let computer = Computer::new();
        assert_eq!(
            computer.error("repair"),
            "Missing browser setting. Run: ytmusicfs config set browser brave"
        );
        computer.print("config set browser brave");
        assert_eq!(
            computer.print("repair"),
            "Liked songs repair: checked 0, repaired 0, removed 0, skipped 0, failed 0\n"
        );
        let computer = dead_songs();
        let nothing = Answer::Json(search(&[]));
        let refused = Answer::Error(400, String::new());
        computer
            .youtube
            .set_answers("search", vec![nothing, refused]);
        let (code, output, _) = computer.run("repair");
        assert_eq!(code, Ok(1));
        assert_eq!(
            output,
            "Liked songs repair: checked 2, repaired 0, removed 0, skipped 1, failed 1\n"
        );
    }

    #[test]
    fn logs_show_the_last_lines() {
        let computer = Computer::new();
        let file = computer.display(".cache/ytmusicfs/logs/ytmusicfs.log");
        let (code, output, errors) = computer.run("logs");
        assert_eq!((code, output.as_str()), (Ok(1), ""));
        assert_eq!(errors, format!("No log file found at {file}\n"));
        let lines: Vec<_> = (1..=60).map(|number| format!("line {number}\n")).collect();
        computer.write(".cache/ytmusicfs/logs/ytmusicfs.log", &lines.concat());
        assert_eq!(computer.print("logs"), lines[10..].concat());
        assert_eq!(computer.print("logs --tail 2"), "line 59\nline 60\n");
        assert_eq!(computer.print("logs --tail 99 --debug"), lines.concat());
        assert_eq!(computer.print("logs --path"), format!("{file}\n"));
    }

    #[test]
    fn a_service_is_installed_and_enabled() {
        let computer = Computer::new();
        let fails = || {
            let (code, output, errors) = computer.run("service install");
            assert_eq!((code, output.as_str()), (Ok(1), ""));
            assert!(errors.starts_with("Missing saved mount settings. Run: ytmusicfs mount"));
        };
        fails();
        computer.print("config set mount-point music");
        fails();
        computer.print("config set browser brave");
        computer.youtube.add_program("systemctl");
        let file = computer.display(".config/systemd/user/ytmusicfs.service");
        assert_eq!(
            computer.print("service install"),
            format!("Installed {file}\nsystemctl daemon-reload: ok\nsystemctl enable: ok\n")
        );
        assert_eq!(
            computer.youtube.calls(),
            [
                "systemctl --user daemon-reload",
                "systemctl --user enable ytmusicfs.service"
            ]
        );
        let text = std::fs::read_to_string(&file).unwrap();
        let start = "ExecStart=\"/apps/ytmusicfs\" mount --foreground --log\n";
        assert!(text.contains(start), "{text}");
        let path = computer.host.path.to_string_lossy();
        assert!(text.contains(&format!("Environment=\"PATH={path}\"\n")));

        computer.youtube.fail_program("systemctl", "no bus");
        let (code, output, errors) = computer.run("service install");
        assert_eq!((code, output), (Ok(1), format!("Installed {file}\n")));
        assert_eq!(errors, "systemctl daemon-reload failed: no bus\n");
    }

    #[test]
    fn a_service_can_be_removed() {
        let computer = Computer::new();
        let (code, output, errors) = computer.run("service uninstall");
        assert_eq!((code, output.as_str()), (Ok(1), ""));
        assert_eq!(errors, "The service is not installed.\n");
        computer.write(".config/systemd/user/ytmusicfs.service", "");
        let file = computer.display(".config/systemd/user/ytmusicfs.service");
        computer.youtube.add_program("systemctl");
        computer.youtube.fail_program("systemctl", "no bus");
        let (code, output, errors) = computer.run("service uninstall");
        assert_eq!((code, output.as_str()), (Ok(1), ""));
        assert_eq!(errors, "systemctl disable failed: no bus\n");
        assert!(Path::new(&file).exists());
        std::fs::remove_file(computer.youtube.programs().join("systemctl.fails")).unwrap();
        assert_eq!(
            computer.print("service uninstall"),
            format!("systemctl disable: ok\nRemoved {file}\nsystemctl daemon-reload: ok\n")
        );
        assert!(!Path::new(&file).exists());
        let calls = computer.youtube.calls();
        assert_eq!(calls[1], "systemctl --user disable ytmusicfs.service");
    }

    #[test]
    fn setup_downloads_what_a_mount_needs() {
        let computer = Computer::new();
        assert!(
            computer
                .error("setup")
                .starts_with("Failed to download yt-dlp: ")
        );
        tools::tests::publish_both(&computer.youtube);
        assert_eq!(
            computer.print("setup"),
            "Downloading yt-dlp (0 MB)\nInstalled yt-dlp 2026.12.12\n\
             Downloading deno (0 MB)\nInstalled deno 2.9.10\n"
        );
        assert_eq!(
            computer.print("setup"),
            "yt-dlp is up to date\ndeno is up to date\n"
        );
        assert!(computer.path(".local/share/ytmusicfs/bin/deno").exists());
    }

    #[test]
    fn the_window_gets_everything_at_once() {
        let computer = Computer::new();
        let report =
            || -> Value { serde_json::from_str(&computer.print("status --json")).unwrap() };
        assert_eq!(
            report(),
            json!({
                "version": VERSION,
                "mount_point": null,
                "default_mount_point": computer.path("Music/ytmusic"),
                "browser": null,
                "browsers": [],
                "browser_problem": null,
                "active_mount": null,
                "checks": {
                    "fusermount": false,
                    "yt_dlp": true,
                    "js_runtime": false,
                    "cache_writable": true,
                },
                "fuse_install_command": null,
                "service": {
                    "available": false,
                    "enabled": false,
                    "broken": false,
                    "problem": null,
                },
                "cache": {"songs": 0, "bytes": 0},
            })
        );
        for name in ["fusermount3", "deno", "systemctl"] {
            computer.youtube.add_program(name);
        }
        std::fs::remove_file(computer.youtube.ytdlp()).unwrap();
        computer.write(".config/vivaldi/Local State", "{}");
        computer.print("config set browser vivaldi");
        computer.print("config set mount-point music");
        computer.set_mounted("music");
        computer.write("os-release", "ID=ubuntu\n");
        computer.write(".cache/ytmusicfs/audio/a.m4a", "12345");
        computer.write(".cache/ytmusicfs/audio/a.status", "1");
        computer.write(".cache/ytmusicfs/audio/b.m4a", "123");
        computer.print("service install");
        let link = ".config/systemd/user/default.target.wants/ytmusicfs.service";
        let link = computer.path(link);
        std::fs::create_dir_all(link.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink("anywhere", link).unwrap();
        assert_eq!(
            report(),
            json!({
                "version": VERSION,
                "mount_point": computer.path("music"),
                "default_mount_point": computer.path("Music/ytmusic"),
                "browser": "vivaldi",
                "browsers": [{"label": "Vivaldi", "value": "vivaldi"}],
                "browser_problem": null,
                "active_mount": computer.path("music"),
                "checks": {
                    "fusermount": true,
                    "yt_dlp": false,
                    "js_runtime": true,
                    "cache_writable": true,
                },
                "fuse_install_command": "sudo apt install fuse3",
                // Nothing is at /apps/ytmusicfs.
                "service": {
                    "available": true,
                    "enabled": true,
                    "broken": true,
                    "problem": null,
                },
                "cache": {"songs": 2, "bytes": 9},
            })
        );
        let program = computer.path("mountinfo");
        let host = Host {
            program,
            ..computer.host.clone()
        };
        assert_eq!(answer(&host, "service install", "").0, Ok(0));
        assert_eq!(report()["service"]["broken"], false);
        std::fs::remove_file(computer.path(".config/systemd/user/ytmusicfs.service")).unwrap();
        let removed =
            json!({"available": true, "enabled": false, "broken": false, "problem": null});
        assert_eq!(report()["service"], removed);
    }

    #[test]
    fn a_service_can_be_controlled() {
        let computer = Computer::new();
        let (code, _, errors) = computer.run("service start");
        assert_eq!(
            (code, errors.as_str()),
            (Ok(1), "Missing systemctl in PATH.\n")
        );
        computer.youtube.add_program("systemctl");
        for action in ["start", "stop", "restart", "status"] {
            assert_eq!(
                computer.print(&format!("service {action}")),
                format!("systemctl {action}: ok\n")
            );
            let calls = computer.youtube.calls();
            let expected = format!("systemctl --user {action} ytmusicfs.service");
            assert_eq!(calls.last(), Some(&expected));
        }
    }

    /// A `launchctl` that knows one agent. It ends a while after it was asked to.
    const LAUNCHCTL: &str = r#"
cd "${0%/*}"
echo "launchctl $*" >>calls
case $1 in
    print)
        [ -f state ] || exit 113
        cat state
        if [ -f ends ]; then rm state ends; fi
        ;;
    bootstrap) echo "state = running" >state ;;
    bootout)
        echo "state = SIGTERMed" >state; : >ends
        echo 'Boot-out failed: 36: Operation now in progress' >&2
        exit 36
        ;;
esac"#;

    #[test]
    fn a_mac_starts_an_agent_at_login() {
        let computer = Computer::mac("27.0");
        computer.print("config set mount-point music");
        computer.print("config set browser brave");
        let service = || {
            let report: Value = serde_json::from_str(&computer.print("status --json")).unwrap();
            report["service"].clone()
        };
        let expected = |available: bool, enabled: bool| {
            json!({
                "available": available, "enabled": enabled, "broken": enabled, "problem": null
            })
        };
        assert_eq!(service(), expected(false, false));
        for action in ["start", "stop", "restart", "status"] {
            let (code, output, errors) = computer.run(&format!("service {action}"));
            assert_eq!((code, output.as_str()), (Ok(1), ""));
            assert_eq!(errors, "Missing launchctl in PATH.\n");
        }

        let folder = computer.youtube.programs();
        fake_youtube::write_program(&folder.join("launchctl"), LAUNCHCTL);
        let file = "Library/LaunchAgents/io.github.astrovm.YTMusicFS.mount.plist";
        let file = computer.display(file);
        assert_eq!(
            computer.print("service install"),
            format!("Installed {file}\n")
        );
        // Nothing is at /apps/ytmusicfs.
        assert_eq!(service(), expected(true, true));

        let domain = format!("gui/{}", nix::unistd::getuid());
        let agent = format!("{domain}/io.github.astrovm.YTMusicFS.mount");
        let calls = |line: &str, code: u8, text: &str, expected: &[&str]| {
            let _none = std::fs::remove_file(folder.join("calls"));
            let (result, output, errors) = computer.run(line);
            assert_eq!(
                (result, output, errors.as_str()),
                (Ok(code), text.into(), "")
            );
            let expected = expected.iter().map(|call| format!("launchctl {call}"));
            assert_eq!(computer.youtube.calls(), expected.collect::<Vec<_>>());
        };
        let print = format!("print {agent}");
        let nothing = "The service does not run.\n";
        calls("service stop", 0, nothing, &[&print]);
        calls("service status", 1, nothing, &[&print]);
        let bootstrap = format!("bootstrap {domain} {file}");
        let started = "launchctl bootstrap: ok\n";
        calls("service start", 0, started, &[&print, &bootstrap]);
        calls("service status", 0, "The service runs.\n", &[&print]);
        calls("service start", 0, "The service runs.\n", &[&print]);
        // It waits for the end. Then macOS reads the file again.
        let bootout = format!("bootout {agent}");
        let restarted = "launchctl bootout: ok\nlaunchctl bootstrap: ok\n";
        let restart = [&print, &bootout, &print, &print, &bootstrap].map(String::as_str);
        calls("service restart", 0, restarted, &restart);
        let stopped = "launchctl bootout: ok\n";
        calls("service stop", 0, stopped, &restart[..4]);
        // The mount ended by itself.
        std::fs::write(folder.join("state"), "state = not running\n").unwrap();
        calls("service status", 1, nothing, &[&print]);
        calls("service start", 0, restarted, &restart);
        std::fs::remove_file(folder.join("state")).unwrap();
        let started = "launchctl bootstrap: ok\n";
        calls("service restart", 0, started, &[&print, &bootstrap]);

        assert_eq!(
            computer.print("service uninstall"),
            format!("Removed {file}\n")
        );
        assert_eq!(service(), expected(true, false));
        // What runs goes on, because nothing could start it again.
        std::fs::write(folder.join("state"), "state = running\n").unwrap();
        std::fs::remove_file(folder.join("calls")).unwrap();
        for (action, is_running) in [("restart", true), ("start", false)] {
            if !is_running {
                std::fs::remove_file(folder.join("state")).unwrap();
            }
            let (code, output, errors) = computer.run(&format!("service {action}"));
            assert_eq!((code, output.as_str()), (Ok(1), ""));
            assert_eq!(
                errors,
                "The service is not installed. Run: ytmusicfs service install\n"
            );
        }
        assert_eq!(
            computer.youtube.calls(),
            vec![format!("launchctl {print}"); 2]
        );
    }

    /// People can switch off what starts at login, in the settings of macOS.
    #[test]
    fn a_mac_says_when_it_does_not_start_an_agent() {
        let computer = Computer::mac("27.0");
        computer.print("config set mount-point music");
        computer.print("config set browser brave");
        let programs = computer.youtube.programs();
        let question = |answer: &str| {
            let script = format!("echo \"$1 $2 $3 $5\" >\"${{0%/*}}/asked\"\n{answer}");
            fake_youtube::write_program(&programs.join("osascript"), &script);
        };
        let problem = || {
            let report: Value = serde_json::from_str(&computer.print("status --json")).unwrap();
            report["service"]["problem"].clone()
        };
        question("echo 2");
        fake_youtube::write_program(&programs.join("launchctl"), LAUNCHCTL);
        // There is no agent yet.
        assert_eq!(problem(), Value::Null);
        assert!(!programs.join("asked").exists());
        let file = "Library/LaunchAgents/io.github.astrovm.YTMusicFS.mount.plist";
        let file = computer.display(file);
        let expected = "macOS does not start YTMusicFS at login. Turn it on in System Settings > \
                        General > Login Items & Extensions.";
        assert_eq!(
            computer.print("service install"),
            format!("Installed {file}\n{expected}\n")
        );
        assert_eq!(problem(), expected);
        let asked = std::fs::read_to_string(programs.join("asked")).unwrap();
        assert_eq!(asked, format!("-l JavaScript -e {file}\n"));
        for answer in ["echo 1", "echo 0", "echo 22", "exit 1"] {
            question(answer);
            assert_eq!(problem(), Value::Null, "{answer}");
        }
        question("echo 2");
        // It is there, so macOS allows it.
        std::fs::write(programs.join("state"), "state = not running\n").unwrap();
        assert_eq!(problem(), Value::Null);
        std::fs::remove_file(programs.join("state")).unwrap();
        assert_eq!(problem(), expected);
        std::fs::remove_file(programs.join("osascript")).unwrap();
        assert_eq!(problem(), Value::Null);
    }

    #[test]
    fn a_mac_restarts_an_agent_one_at_a_time() {
        let computer = Computer::mac("27.0");
        computer.write(
            "Library/LaunchAgents/io.github.astrovm.YTMusicFS.mount.plist",
            "",
        );
        let program = computer.youtube.programs().join("launchctl");
        fake_youtube::write_program(&program, LAUNCHCTL);
        let config = Config::new(&computer.host.home, None).unwrap();
        let turn = config.take_turn("service").unwrap();
        // This only looks.
        assert_eq!(computer.run("service status").0, Ok(1));
        let calls = computer.youtube.calls().len();
        std::thread::scope(|scope| {
            let restart = scope.spawn(|| computer.run("service restart").0);
            std::thread::sleep(Duration::from_millis(200));
            assert_eq!(computer.youtube.calls().len(), calls);
            drop(turn);
            assert_eq!(restart.join().unwrap(), Ok(0));
        });
    }

    #[test]
    fn a_mac_says_why_an_agent_does_not_stop() {
        let mut computer = Computer::mac("27.0");
        computer.host.timing.shutdown = Duration::from_millis(200);
        computer.write(
            "Library/LaunchAgents/io.github.astrovm.YTMusicFS.mount.plist",
            "",
        );
        let program = computer.youtube.programs().join("launchctl");
        for (script, reason) in [
            (
                "[ $1 != bootout ] || { echo 'not now' >&2; exit 5; }",
                "not now",
            ),
            ("", "The service still runs."),
        ] {
            fake_youtube::write_program(&program, script);
            for action in ["stop", "restart"] {
                let (code, output, errors) = computer.run(&format!("service {action}"));
                assert_eq!((code, output.as_str()), (Ok(1), ""));
                assert_eq!(errors, format!("launchctl bootout failed: {reason}\n"));
            }
        }
    }

    /// macOS starts such an app from a folder that is gone after the next start of the Mac.
    #[test]
    fn a_mac_starts_nothing_from_a_folder_that_goes_away() {
        let mut computer = Computer::mac("27.0");
        computer.print("config set mount-point music");
        computer.print("config set browser brave");
        computer.host.program = "/private/var/AppTranslocation/1/d/YTMusicFS.app/ytmusicfs".into();
        let (code, output, errors) = computer.run("service install");
        assert_eq!((code, output.as_str()), (Ok(1), ""));
        assert_eq!(errors, "Move YTMusicFS to the Applications folder first.\n");
        assert!(!computer.path("Library").exists());
    }

    /// The mount table of a Mac with a mount, and the socket of its program.
    fn mac_mount(computer: &Computer, folder: &str) -> (String, UnixListener) {
        let socket = computer.path("nfs");
        let _old = std::fs::remove_file(&socket);
        let (path, folder) = (socket.display(), computer.display(folder));
        let table = format!("<{path}>:/ytmusicfs on {folder} (nfs, nodev, read-only)\n");
        (table, UnixListener::bind(&socket).unwrap())
    }

    #[test]
    fn a_mac_waits_for_the_folder_of_a_program_that_ended() {
        let mut computer = Computer::mac("27.0");
        // Without yt-dlp, a mount ends right after it looked for others.
        computer.host.path = OsString::new();
        let (table, program) = mac_mount(&computer, "music");
        computer.set_mac_mounts(&table);
        let line = "mount -f -m music -b brave";
        let active = format!(
            "YTMusicFS is already mounted at {}. Run: ytmusicfs unmount",
            computer.display("music")
        );
        // This one answers, so it stays.
        let start = Instant::now();
        assert_eq!(computer.error(line), active);
        assert!(start.elapsed() < Duration::from_secs(5));
        drop(program);
        // A program that another test starts can still have the socket for a moment.
        eventually("the end of the socket", || {
            UnixStream::connect(computer.path("nfs")).is_err()
        });
        for is_there in [true, false] {
            if !is_there {
                std::fs::remove_file(computer.path("nfs")).unwrap();
            }
            computer.set_mac_mounts(&table);
            std::thread::scope(|scope| {
                let waits = scope.spawn(|| computer.error(line));
                std::thread::sleep(Duration::from_millis(300));
                assert!(!waits.is_finished());
                computer.set_mac_mounts("");
                let error = waits.join().unwrap();
                assert_eq!(error, "Missing yt-dlp in PATH. Run: ytmusicfs setup");
            });
        }
        // Not forever.
        computer.set_mac_mounts(&table);
        computer.host.timing.shutdown = Duration::from_millis(200);
        assert_eq!(computer.error(line), active);
        // Nothing unmounts it on Linux.
        computer.host.timing.shutdown = Duration::from_secs(60);
        computer.host.platform = Platform::Linux;
        computer.host.mounts = computer.path("mountinfo");
        computer.set_mounted("music");
        assert_eq!(computer.error(line), active);
    }

    #[test]
    fn a_mac_unmounts_with_its_own_program() {
        let computer = Computer::mac("27.1");
        assert_eq!(
            computer.error("unmount"),
            "No active ytmusicfs mount found."
        );
        let music = computer.display("my music");
        let (table, program) = mac_mount(&computer, "my music");
        let table = format!(
            "<{0}/old>:/ytmusicfs on {music} (nfs, nodev)\n\
             {table}\
             <{0}/other>:/ytmusicfs on /strange (apfs, local)\n\
             <{0}/other>:/other on /other (nfs, nodev)\n\
             server:/ytmusicfs on /server (nfs, nodev)\n",
            computer.home.path().display()
        );
        computer.set_mac_mounts(&table);
        assert!(
            computer
                .print("status")
                .ends_with(&format!("Active mount: {music}\n"))
        );
        assert_eq!(computer.error("unmount"), "Missing umount in PATH.");
        computer.youtube.add_program("umount");
        assert_eq!(computer.print("unmount"), "");
        // Nobody would answer when macOS asks to unmount.
        drop(program);
        assert_eq!(computer.print("unmount"), "");
        // Someone cleaned up. It can still work.
        std::fs::remove_file(computer.path("nfs")).unwrap();
        assert_eq!(computer.print("unmount"), "");
        let [plain, forced] = ["umount", "umount -f"].map(|name| format!("{name} {music}"));
        assert_eq!(computer.youtube.calls(), [plain.clone(), forced, plain]);
    }

    #[test]
    fn a_mac_needs_a_version_that_can_mount() {
        for (version, works) in [
            ("27.0", true),
            ("27", true),
            ("28.1.2", true),
            ("26.9", false),
            ("x", false),
        ] {
            let computer = Computer::mac(version);
            computer.youtube.add_program("deno");
            let (code, output, _) = computer.run("doctor");
            let mount = if works { "ok" } else { "missing" };
            assert_eq!(
                (code, output),
                (
                    Ok(u8::from(!works)),
                    format!(
                        "macOS 27 or later: {mount}\nyt-dlp: ok\njs runtime: ok\n\
                         cache dir writable: ok\n"
                    )
                )
            );
            let report: Value = serde_json::from_str(&computer.print("status --json")).unwrap();
            assert_eq!(report["checks"]["fusermount"], works);
            assert_eq!(report["fuse_install_command"], Value::Null);
        }
        let computer = Computer::mac("27.0");
        std::fs::remove_file(computer.path("SystemVersion.plist")).unwrap();
        assert!(computer.run("doctor").1.contains("later: missing\n"));
    }

    /// From macOS 27 on, nobody reads the data of another app until someone allows it.
    #[test]
    fn a_mac_can_refuse_the_browser() {
        let computer = Computer::mac("27.0");
        computer.youtube.add_program("deno");
        let support = "Library/Application Support";
        for folder in ["Firefox", "BraveSoftware/Brave-Browser"] {
            for file in ["profiles.ini", "Local State", "refused"] {
                computer.write(&format!("{support}/{folder}/{file}"), "");
            }
        }
        let report = || {
            let report: Value = serde_json::from_str(&computer.print("status --json")).unwrap();
            (
                report["browsers"].clone(),
                report["browser_problem"].clone(),
            )
        };
        // Firefox is not there anymore.
        let brave = json!([{"label": "Brave", "value": "brave"}]);
        let problem = "macOS does not let YTMusicFS read the data of Brave. Turn on Brave for \
                       YTMusicFS in System Settings > Privacy & Security > Files & Folders.";
        assert_eq!(report(), (brave.clone(), problem.into()));
        let (code, output, _) = computer.run("doctor");
        assert_eq!(code, Ok(1));
        assert!(output.ends_with(&format!("cache dir writable: ok\n{problem}\n")));
        assert_eq!(
            computer.error("mount --foreground --mount-point music --browser brave"),
            format!("Mount failed: {problem}")
        );
        let request = json!({"id": 1, "do": "search", "text": "x"}).to_string();
        let (_, answer, _) = computer.answer("player", &request);
        assert!(answer.contains(problem), "{answer}");

        computer.print("config set browser firefox");
        let gone = "macOS does not let YTMusicFS read the data of Firefox, because Firefox is not \
                    installed. Choose another browser.";
        assert_eq!(report(), (brave.clone(), gone.into()));

        computer.print("config set browser brave");
        let refused = format!("{support}/BraveSoftware/Brave-Browser/refused");
        std::fs::remove_file(computer.path(&refused)).unwrap();
        assert_eq!(report(), (brave, Value::Null));
        computer.print("doctor");
        computer.print("config set browser other");
        assert_eq!(report().1, Value::Null);
    }

    #[test]
    fn a_mac_can_refuse_the_folder_for_the_music() {
        let mut computer = Computer::mac("27.0");
        computer.write("Documents/refused", "");
        // Nobody can make this one.
        std::os::unix::fs::symlink("/missing/music", computer.path("Documents/music")).unwrap();
        let mount = |computer: &Computer, folder: &str| {
            computer.error(&format!(
                "mount --foreground --mount-point {folder} --browser brave"
            ))
        };
        let documents = computer.display("Documents");
        let end = "in System Settings > Privacy & Security > Files & Folders.";
        for (in_terminal, who) in [(false, "YTMusicFS"), (true, "your terminal")] {
            computer.host.privacy.in_terminal = in_terminal;
            for folder in ["Documents", "Documents/music"] {
                let path = computer.display(folder);
                assert_eq!(
                    mount(&computer, folder),
                    format!(
                        "macOS does not let YTMusicFS use {path}. Choose another folder, or allow \
                         this one for {who} {end}"
                    )
                );
            }
        }
        computer.host.platform = Platform::Linux;
        let error = mount(&computer, "Documents/music");
        assert!(error.starts_with(&format!("Failed to create {documents}/music: ")));
    }

    #[test]
    fn a_skin_is_saved_where_the_window_wants_it() {
        let computer = Computer::new();
        let checksum = sha256(b"a skin");
        let command = format!("skin 0a1b {checksum} skins/One.wsz");
        let error = computer.error(&command);
        assert_eq!(error, "Cannot download this skin: http status: 404");
        let skin = Answer::WholeAudio(b"a skin".to_vec());
        computer.youtube.set_answers("/skins/0a1b.wsz", vec![skin]);
        assert_eq!(computer.print(&command), "");
        assert_eq!(
            std::fs::read(computer.path("skins/One.wsz")).unwrap(),
            b"a skin"
        );
    }
}
