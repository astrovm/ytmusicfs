//! The mount that starts when someone logs in: a systemd user service, or a launch agent on a Mac.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::Result;
use nix::unistd::getuid;
use serde_json::{Value, json};

use crate::cli::{Host, Terminal};
use crate::config::Config;
use crate::system::{self, LOGIN_ITEMS, Platform};

const UNIT: &str = ".config/systemd/user/ytmusicfs.service";
const LINK: &str = ".config/systemd/user/default.target.wants/ytmusicfs.service";

const AGENT: &str = "Library/LaunchAgents/io.github.astrovm.YTMusicFS.mount.plist";
const LABEL: &str = "io.github.astrovm.YTMusicFS.mount";
/// Asks macOS about an agent. Two means that someone switched it off in its settings.
const QUESTION: &str = "ObjC.import('ServiceManagement'); function run(files) { return \
     $.SMAppService.statusForLegacyURL($.NSURL.fileURLWithPath(files[0])); }";
const SWITCHED_OFF: &str = "2";
/// Between looking whether a stopped agent has ended.
const LOOK: Duration = Duration::from_millis(100);

/// What to do with a service that is installed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Start,
    Stop,
    Restart,
    Status,
}

/// Where the file of the service is.
fn file(host: &Host) -> PathBuf {
    host.home.join(match host.platform {
        Platform::Linux => UNIT,
        Platform::Mac => AGENT,
    })
}

/// What the window shows about the service.
pub fn report(host: &Host) -> Value {
    let text = std::fs::read_to_string(file(host)).ok();
    let (manager, is_enabled, program) = match host.platform {
        Platform::Linux => (
            "systemctl",
            // systemd ignores a link to a file that someone deleted.
            host.home.join(LINK).is_symlink(),
            text.as_deref().and_then(started_by_unit),
        ),
        // It starts everything in the folder.
        Platform::Mac => (
            "launchctl",
            true,
            text.as_deref().and_then(started_by_agent),
        ),
    };
    json!({
        "available": system::which(manager, &host.path).is_some(),
        "enabled": text.is_some() && is_enabled,
        // For example after an AppImage was moved.
        "broken": program.is_some_and(|program| !program.exists()),
        "problem": problem(host),
    })
}

/// Why macOS does not start the mount at login, and what helps.
fn problem(host: &Host) -> Option<String> {
    let file = file(host);
    if host.platform == Platform::Linux || !file.exists() {
        return None;
    }
    // The question takes a while, and it is only open when the agent is not there.
    let launchctl = system::which("launchctl", &host.path)?;
    if state(&launchctl).is_some() {
        return None;
    }
    let mut question = Command::new(system::which("osascript", &host.path)?);
    let question = question.args(["-l", "JavaScript", "-e", QUESTION]);
    let answer = question.arg(file).output().ok()?.stdout;
    (String::from_utf8_lossy(&answer).trim() == SWITCHED_OFF)
        .then(|| format!("macOS does not start YTMusicFS at login. Turn it on in {LOGIN_ITEMS}."))
}

/// The agent's name for `launchctl`.
fn target() -> String {
    format!("{}/{LABEL}", domain())
}

fn domain() -> String {
    format!("gui/{}", getuid())
}

/// What `launchctl` says about the agent. `None` when it does not have it.
fn state(launchctl: &Path) -> Option<String> {
    let output = Command::new(launchctl).args(["print", &target()]).output();
    let output = output.ok().filter(|output| output.status.success())?;
    Some(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Makes the mount start at every login from now on.
pub fn install(host: &Host, terminal: &mut Terminal) -> Result<u8> {
    let file = file(host);
    // Here macOS shows an app that was never moved after its download, until the next start.
    if host.program.iter().any(|name| name == "AppTranslocation") {
        terminal.complain("Move YTMusicFS to the Applications folder first.")?;
        return Ok(1);
    }
    let (program, path) = (host.program.to_string_lossy(), host.path.to_string_lossy());
    let text = match host.platform {
        Platform::Linux => unit(&program, &path),
        Platform::Mac => agent(&program, &path),
    };
    std::fs::create_dir_all(file.with_file_name(""))?;
    std::fs::write(&file, text)?;
    terminal.print(format!("Installed {}", file.display()))?;
    if host.platform == Platform::Mac {
        if let Some(problem) = problem(host) {
            terminal.print(problem)?;
        }
        return Ok(0);
    }
    match systemctl(host, "daemon-reload", terminal)? {
        0 => systemctl(host, "enable", terminal),
        code => Ok(code),
    }
}

pub fn uninstall(host: &Host, terminal: &mut Terminal) -> Result<u8> {
    let file = file(host);
    if !file.exists() {
        terminal.complain("The service is not installed.")?;
        return Ok(1);
    }
    let is_unit = host.platform == Platform::Linux;
    if is_unit {
        let code = systemctl(host, "disable", terminal)?;
        if code != 0 {
            return Ok(code);
        }
    }
    std::fs::remove_file(&file)?;
    terminal.print(format!("Removed {}", file.display()))?;
    if is_unit {
        systemctl(host, "daemon-reload", terminal)
    } else {
        Ok(0)
    }
}

pub fn control(host: &Host, action: Action, terminal: &mut Terminal) -> Result<u8> {
    if host.platform == Platform::Mac {
        return launchctl(host, action, terminal);
    }
    let action = match action {
        Action::Start => "start",
        Action::Stop => "stop",
        Action::Restart => "restart",
        Action::Status => "status",
    };
    systemctl(host, action, terminal)
}

/// The program that our unit starts.
fn started_by_unit(unit: &str) -> Option<PathBuf> {
    let mut lines = unit.lines();
    let quoted = lines.find_map(|line| line.strip_prefix("ExecStart=\""))?;
    let (quoted, _) = quoted.rsplit_once("\" mount --foreground")?;
    let mut program = String::new();
    let mut characters = quoted.chars();
    while let Some(character) = characters.next() {
        program.push(character);
        // The next one is escaped with the same character, or with a backslash before it.
        match character {
            '\\' => {
                program.pop();
                program.extend(characters.next());
            }
            '%' => {
                characters.next();
            }
            _ => {}
        }
    }
    Some(program.into())
}

/// The service gets today's `PATH`, because systemd's own does not have the folders where
/// `yt-dlp` and JavaScript runtimes usually are.
fn unit(program: &str, path: &str) -> String {
    let quote = |text: &str| {
        let text = text.replace('\\', "\\\\").replace('"', "\\\"");
        format!("\"{}\"", text.replace('%', "%%"))
    };
    // systemd replaces variables in arguments, but not in the name of the program.
    let program = quote(program);
    let path = quote(&format!("PATH={path}"));
    format!(
        "[Unit]\n\
         Description=YTMusicFS mount\n\
         \n\
         [Service]\n\
         Type=simple\n\
         Environment={path}\n\
         ExecStart={program} mount --foreground --log\n\
         ExecStop={program} unmount\n\
         Restart=on-failure\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n"
    )
}

fn systemctl(host: &Host, action: &str, terminal: &mut Terminal) -> Result<u8> {
    let Some(program) = system::which("systemctl", &host.path) else {
        terminal.complain("Missing systemctl in PATH.")?;
        return Ok(1);
    };
    let mut command = Command::new(program);
    command.args(["--user", action]);
    if action != "daemon-reload" {
        command.arg("ytmusicfs.service");
    }
    say(&mut command, &format!("systemctl {action}"), terminal)
}

/// Runs a command, and tells how it went.
fn say(command: &mut Command, name: &str, terminal: &mut Terminal) -> Result<u8> {
    if let Err(error) = system::run(command) {
        terminal.complain(format!("{name} failed: {error:#}"))?;
        return Ok(1);
    }
    terminal.print(format!("{name}: ok"))?;
    Ok(0)
}

/// `launchctl` fails when things are already as they should be, so this looks first.
fn launchctl(host: &Host, action: Action, terminal: &mut Terminal) -> Result<u8> {
    let Some(program) = system::which("launchctl", &host.path) else {
        terminal.complain("Missing launchctl in PATH.")?;
        return Ok(1);
    };
    // While another one restarts it, the new agent would look like one that does not end.
    let config = Config::new(&host.home, None)?;
    let _turn = (action != Action::Status).then(|| config.take_turn("service"));
    let state = || state(&program);
    let now = state();
    let runs = now
        .as_ref()
        .is_some_and(|text| text.contains("state = running"));
    let is_done = match action {
        Action::Start => runs,
        Action::Stop => now.is_none(),
        Action::Restart => false,
        Action::Status => true,
    };
    if is_done {
        let text = if runs { "runs" } else { "does not run" };
        terminal.print(format!("The service {text}."))?;
        return Ok(u8::from(action == Action::Status && !runs));
    }
    let file = file(host);
    if action != Action::Stop && !file.exists() {
        terminal.complain("The service is not installed. Run: ytmusicfs service install")?;
        return Ok(1);
    }
    if now.is_some() {
        // This only asks the mount to end, and it can complain that the end needs time. macOS
        // ends it by force after 5 seconds.
        let asked = system::run(Command::new(&program).args(["bootout", &target()]));
        let start = Instant::now();
        while state().is_some() {
            if start.elapsed() > host.timing.shutdown {
                let error = asked.err();
                let error = error.unwrap_or_else(|| anyhow::anyhow!("The service still runs."));
                terminal.complain(format!("launchctl bootout failed: {error:#}"))?;
                return Ok(1);
            }
            std::thread::sleep(LOOK);
        }
        terminal.print("launchctl bootout: ok")?;
    }
    if action == Action::Stop {
        return Ok(0);
    }
    // Only this reads the file again, which can be new.
    let mut command = Command::new(&program);
    command.args(["bootstrap", &domain()]).arg(file);
    say(&mut command, "launchctl bootstrap", terminal)
}

/// The program that our agent starts.
fn started_by_agent(agent: &str) -> Option<PathBuf> {
    let (_, arguments) = agent.split_once("<key>ProgramArguments</key>")?;
    let (_, program) = arguments.split_once("<string>")?;
    let (program, _) = program.split_once("</string>")?;
    let program = program.replace("&lt;", "<").replace("&gt;", ">");
    Some(program.replace("&amp;", "&").into())
}

/// It also gets today's `PATH`. macOS names the app in its list of what runs in the background,
/// and starts a mount again that crashed, but not one that cannot work.
fn agent(program: &str, path: &str) -> String {
    let quote = |text: &str| {
        let text = text.replace('&', "&amp;").replace('<', "&lt;");
        text.replace('>', "&gt;")
    };
    let (program, path) = (quote(program), quote(path));
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>{LABEL}</string>
	<key>AssociatedBundleIdentifiers</key>
	<string>io.github.astrovm.YTMusicFS</string>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PATH</key>
		<string>{path}</string>
	</dict>
	<key>ProgramArguments</key>
	<array>
		<string>{program}</string>
		<string>mount</string>
		<string>--foreground</string>
		<string>--log</string>
	</array>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<dict>
		<key>Crashed</key>
		<true/>
	</dict>
	<key>ProcessType</key>
	<string>Interactive</string>
</dict>
</plist>
"#
    )
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    #[test]
    fn a_service_names_its_program() {
        for program in ["/usr/bin/ytmusicfs", "/a b/$x%\"\\n%%&lt;<&>.AppImage"] {
            let path = Some(Path::new(program).to_owned());
            assert_eq!(started_by_unit(&unit(program, "/bin")), path);
            assert_eq!(started_by_agent(&agent(program, "/bin")), path);
        }
        assert_eq!(started_by_unit("ExecStart=\"/bin/other\" -x"), None);
        assert_eq!(started_by_unit(""), None);
        assert_eq!(started_by_agent(""), None);
        // From before there was a log file for it.
        let old = "[Service]\nExecStart=\"/bin/ytmusicfs\" mount --foreground\n";
        assert_eq!(started_by_unit(old), Some("/bin/ytmusicfs".into()));
    }

    #[test]
    fn a_unit_survives_special_characters() {
        assert_eq!(
            unit("/a b/$x%\"\\", "/bin:/100%"),
            "[Unit]\n\
             Description=YTMusicFS mount\n\
             \n\
             [Service]\n\
             Type=simple\n\
             Environment=\"PATH=/bin:/100%%\"\n\
             ExecStart=\"/a b/$x%%\\\"\\\\\" mount --foreground --log\n\
             ExecStop=\"/a b/$x%%\\\"\\\\\" unmount\n\
             Restart=on-failure\n\
             \n\
             [Install]\n\
             WantedBy=default.target\n"
        );
    }

    #[test]
    fn an_agent_survives_special_characters() {
        let text = agent("/a b/<&>/ytmusicfs", "/bin:/a&b");
        let words = [
            "io.github.astrovm.YTMusicFS.mount",
            "io.github.astrovm.YTMusicFS",
            "/bin:/a&amp;b",
            "/a b/&lt;&amp;&gt;/ytmusicfs",
            "mount",
            "--foreground",
            "--log",
            "Interactive",
        ];
        let strings = text.split("<string>").skip(1);
        let strings: Vec<_> = strings
            .map(|text| text.split_once("</string>").unwrap().0)
            .collect();
        assert_eq!(strings, words);
        for key in ["RunAtLoad", "Crashed"] {
            let value = text.split_once(&format!("<key>{key}</key>")).unwrap().1;
            assert!(value.trim_start().starts_with("<true/>"), "{key}");
        }
    }
}
