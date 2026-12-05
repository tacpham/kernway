//! Talking to a host: the system's `ssh`, non-interactive.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

use crate::config::Host;

pub fn ssh(host: &Host) -> Command {
    let mut command = Command::new("ssh");
    command.args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "StrictHostKeyChecking=accept-new"]);
    if let Some(port) = host.port {
        command.arg("-p").arg(port.to_string());
    }
    if let Some(identity) = &host.identity {
        command.arg("-i").arg(identity).args(["-o", "IdentitiesOnly=yes"]);
    }
    if let Some(file) = &host.known_hosts {
        command.arg("-o").arg(format!("UserKnownHostsFile={}", file.display()));
    }
    command.arg(&host.user_host);
    command
}

/// `script` with `env` set first, as bash reads it.
fn script_text(env: &[(&str, String)], script: &str) -> String {
    let mut text = String::from("set -euo pipefail\n");
    for (key, value) in env {
        text.push_str(&format!("{key}={}\n", quote(value)));
    }
    text.push_str(script);
    text
}

/// Run `script` with bash on `host`, `env` set first; its output goes to
/// ours. `Ok(code)`: the script's exit status.
pub fn run(host: &Host, env: &[(&str, String)], script: &str) -> Result<i32, String> {
    let text = script_text(env, script);
    let mut child = ssh(host)
        .arg("bash -s")
        .stdin(Stdio::piped())
        .spawn()
        .map_err(|e| format!("ssh: {e}"))?;
    child.stdin.take().unwrap().write_all(text.as_bytes()).map_err(|e| e.to_string())?;
    let status = child.wait().map_err(|e| e.to_string())?;
    status.code().ok_or_else(|| format!("ssh to {} was killed", host.user_host))
}

/// Run `script` on `host` and return what it printed.
pub fn capture(host: &Host, env: &[(&str, String)], script: &str) -> Result<String, String> {
    let mut child = ssh(host)
        .arg("bash -s")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| format!("ssh: {e}"))?;
    child.stdin.take().unwrap().write_all(script_text(env, script).as_bytes()).map_err(|e| e.to_string())?;
    let out = child.wait_with_output().map_err(|e| e.to_string())?;
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Copy `local` to `remote` (a path on `host`), through ssh.
pub fn upload(host: &Host, local: &Path, remote: &str) -> Result<(), String> {
    let file = std::fs::File::open(local).map_err(|e| format!("{}: {e}", local.display()))?;
    let status = ssh(host)
        .arg(format!("mkdir -p \"$(dirname {0})\" && cat > {0}", quote(remote)))
        .stdin(file)
        .status()
        .map_err(|e| format!("ssh: {e}"))?;
    status.success().then_some(()).ok_or_else(|| format!("upload to {} failed ({status})", host.user_host))
}

/// Single-quoted for bash.
pub fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_are_quoted_for_bash() {
        assert_eq!(quote("a b"), "'a b'");
        assert_eq!(quote("it's"), "'it'\\''s'");
        assert_eq!(quote("$(rm -rf /)"), "'$(rm -rf /)'");
    }
}
