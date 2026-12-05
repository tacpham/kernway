//! `kernway deploy` / `rollback` / `releases`, host by host.
//!
//! Per host, in `<dir>` (`/opt/<app>`):
//!
//! 1. upload the tarball; unpack to `releases/<id>`; `sha256sum -c` it;
//! 2. preflight: `bin/<app> <app.check>` in the release, with `shared/env`;
//! 3. swap `current` atomically; on the first deploy install and start the
//!    systemd unit, else `systemctl reload` (SIGUSR2: the KEP-0015 handover);
//! 4. wait until `app.ready-path` answers `X-Release: <id>`; if it does not
//!    within `app.ready-timeout`, point `current` back — the old process never
//!    stopped serving — and fail;
//! 5. keep `app.keep` releases (never the current or the previous one).
//!
//! Hosts go one at a time, in the order listed; the first failure stops the
//! rollout, so a bad release reaches one host.

use std::path::PathBuf;

use crate::config::{Host, Project};
use crate::{build, remote};

/// On the host: unpack, verify, preflight. `$ID`, `$DIR`, `$BIN`, `$CHECK`.
const STAGE: &str = r#"
cd "$DIR"
mkdir -p releases shared
touch shared/env
incoming="releases/.incoming-$ID.tar.gz"
if [ -d "releases/$ID" ]; then
  # A release is immutable, and may be the one serving: never unpack over it.
  rm -f "$incoming"
  echo "$ID is already on this host"
  ( cd "releases/$ID" && sha256sum --quiet --strict -c SHA256SUMS ) || { echo "releases/$ID no longer matches its checksums"; exit 20; }
else
  rm -rf "releases/$ID.tmp" && mkdir "releases/$ID.tmp"
  tar -xzf "$incoming" -C "releases/$ID.tmp" --strip-components=1
  rm -f "$incoming"
  ( cd "releases/$ID.tmp" && sha256sum --quiet --strict -c SHA256SUMS ) || { echo "checksums do not match: release rejected"; rm -rf "releases/$ID.tmp"; exit 20; }
  mv "releases/$ID.tmp" "releases/$ID"
fi
if [ -n "$CHECK" ]; then
  ( cd "releases/$ID" && set -a && . "$DIR/shared/env" && set +a && export PWD="$DIR/releases/$ID" && ./bin/"$BIN" $CHECK ) \
    || { echo "preflight failed ($BIN $CHECK): release not activated"; [ "$(readlink current 2>/dev/null)" = "releases/$ID" ] || rm -rf "releases/$ID"; exit 21; }
fi
"#;

/// On the host: switch to `$ID`, hand over, wait for it, roll back on
/// failure, prune. `$DIR`, `$ID`, `$APP`, `$BIN`, `$PORT`, `$READY`, `$WAIT`,
/// `$KEEP`, `$UNIT`.
const ACTIVATE: &str = r#"
cd "$DIR"
[ -d "releases/$ID" ] || { echo "no release $ID on this host"; exit 22; }
previous=$(readlink current 2>/dev/null || true)
swap() { ln -sfn "$1" current.next && mv -Tf current.next current; }
release_now() {
  curl -fsS -o /dev/null -D - --max-time 2 "http://127.0.0.1:$PORT$READY" 2>/dev/null \
    | tr -d '\r' | awk -F': *' 'tolower($1)=="x-release"{print $2}'
}
swap "releases/$ID"
if [ -f "/etc/systemd/system/$APP.service" ] && systemctl is-active --quiet "$APP"; then
  echo "handing over to $ID (SIGUSR2)"
  sudo systemctl reload "$APP"
else
  echo "first start of $APP with $ID"
  printf '%s\n' "$UNIT" | sudo tee "/etc/systemd/system/$APP.service" >/dev/null
  sudo systemctl daemon-reload
  sudo systemctl enable --now "$APP" || true
fi
for _ in $(seq 1 "$WAIT"); do
  if [ "$(release_now)" = "$ID" ]; then ok=1; break; fi
  sleep 1
done
if [ -z "${ok:-}" ]; then
  echo "$ID did not answer within ${WAIT}s; serving: '$(release_now)'"
  sudo journalctl -u "$APP" -n 30 --no-pager || true
  if [ -n "$previous" ]; then
    swap "$previous"
    echo "current points back to $previous"
  else
    sudo systemctl stop "$APP" || true
  fi
  exit 23
fi
echo "$ID" >> releases/.history
echo "serving $ID"
# Keep the newest $KEEP, and always what current and the previous point at.
keep_also=$(basename "${previous:-none}")
ls -1t releases | grep -v '^\.' | tail -n +$((KEEP + 1)) | while read -r old; do
  [ "$old" = "$ID" ] || [ "$old" = "$keep_also" ] || { rm -rf "releases/$old"; echo "removed old release $old"; }
done
"#;

/// On the host: the release to roll back to — the last one activated before
/// the current, still on disk.
const PREVIOUS: &str = r#"
cd "$DIR"
now=$(basename "$(readlink current 2>/dev/null || echo none)")
[ -f releases/.history ] || { echo "no history"; exit 24; }
tac releases/.history | while read -r id; do
  [ "$id" != "$now" ] && [ -d "releases/$id" ] && { echo "$id"; exit 0; }
done | head -n 1
"#;

const LIST: &str = r#"
cd "$DIR" 2>/dev/null || { echo "  (nothing deployed)"; exit 0; }
now=$(basename "$(readlink current 2>/dev/null || echo none)")
ls -1t releases 2>/dev/null | grep -v '^\.' | while read -r id; do
  if [ "$id" = "$now" ]; then echo "* $id"; else echo "  $id"; fi
done
"#;

pub fn deploy(project: &Project, group: &str, tarball: Option<&str>) -> Result<(), String> {
    let tarball = match tarball {
        Some(path) => PathBuf::from(path),
        None => build::run(project)?,
    };
    let id = release_of(&tarball, &project.name)?;
    let hosts = project.hosts(group)?;
    for host in &hosts {
        println!("== {} ({})", host.user_host, id);
        remote::upload(host, &tarball, &format!("{}/releases/.incoming-{id}.tar.gz", host.dir))?;
        let env = [
            ("ID", id.clone()),
            ("DIR", host.dir.clone()),
            ("BIN", project.binary.clone()),
            ("CHECK", project.check.join(" ")),
        ];
        expect(remote::run(host, &env, STAGE)?, host, "staging")?;
        activate(project, host, &id)?;
    }
    println!("deployed {id} to {} host(s) of `{group}`", hosts.len());
    Ok(())
}

pub fn rollback(project: &Project, group: &str) -> Result<(), String> {
    for host in &project.hosts(group)? {
        let previous = remote::capture(host, &[("DIR", host.dir.clone())], PREVIOUS)?;
        let previous = previous.trim();
        if previous.is_empty() {
            return Err(format!("{}: no earlier release to roll back to", host.user_host));
        }
        println!("== {} -> {previous}", host.user_host);
        activate(project, host, previous)?;
    }
    Ok(())
}

pub fn releases(project: &Project, group: &str) -> Result<(), String> {
    for host in &project.hosts(group)? {
        println!("{}:{}", host.user_host, host.dir);
        remote::run(host, &[("DIR", host.dir.clone())], LIST)?;
    }
    Ok(())
}

fn activate(project: &Project, host: &Host, id: &str) -> Result<(), String> {
    let env = [
        ("DIR", host.dir.clone()),
        ("ID", id.to_string()),
        ("APP", project.name.clone()),
        ("BIN", project.binary.clone()),
        ("PORT", project.port.to_string()),
        ("READY", project.ready_path.clone()),
        ("WAIT", project.ready_timeout.to_string()),
        ("KEEP", project.keep.to_string()),
        ("UNIT", unit(project, host)),
    ];
    expect(remote::run(host, &env, ACTIVATE)?, host, "activation")
}

/// The systemd unit: KEP-0015's handover on reload, readiness by notify,
/// started *through* `current` so a successor follows it.
pub fn unit(project: &Project, host: &Host) -> String {
    let user = host.user_host.split_once('@').map_or("root", |(u, _)| u);
    format!(
        "[Unit]\nDescription={app}\nAfter=network-online.target\nWants=network-online.target\n\n\
         [Service]\nType=notify\nNotifyAccess=all\nUser={user}\n\
         WorkingDirectory={dir}/current\nEnvironment=PWD={dir}/current\nEnvironmentFile={dir}/shared/env\n\
         ExecStart={dir}/current/bin/{bin}\nExecReload=/bin/kill -USR2 $MAINPID\n\
         KillMode=mixed\nRestart=on-failure\nTimeoutStartSec={wait}\n\n\
         [Install]\nWantedBy=multi-user.target\n",
        app = project.name,
        dir = host.dir,
        bin = project.binary,
        wait = project.ready_timeout,
    )
}

/// `<app>-<id>.tar.gz` → `<id>`.
fn release_of(tarball: &std::path::Path, app: &str) -> Result<String, String> {
    let name = tarball.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    name.strip_prefix(&format!("{app}-"))
        .and_then(|rest| rest.strip_suffix(".tar.gz"))
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("{name}: not a release of {app} (expected {app}-<release>.tar.gz)"))
}

fn expect(code: i32, host: &Host, step: &str) -> Result<(), String> {
    (code == 0).then_some(()).ok_or_else(|| format!("{}: {step} failed (exit {code}); rollout stopped", host.user_host))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn project() -> Project {
        Project::parse(PathBuf::from("/p"), "app.name = joypos\napp.port = 8080\ngroup.cloud.hosts = deploy@vps:2222\n").unwrap()
    }

    #[test]
    fn the_release_comes_from_the_tarball_name() {
        let id = release_of(std::path::Path::new("/t/joypos-1.4.2+3f9c2ab.tar.gz"), "joypos").unwrap();
        assert_eq!(id, "1.4.2+3f9c2ab");
        assert!(release_of(std::path::Path::new("/t/other-1.0.tar.gz"), "joypos").is_err());
        assert!(release_of(std::path::Path::new("/t/joypos-.tar.gz"), "joypos").is_err());
    }

    #[test]
    fn the_unit_starts_through_current_and_reloads_by_handover() {
        let p = project();
        let unit = unit(&p, &p.hosts("cloud").unwrap()[0]);
        for line in [
            "Type=notify",
            "NotifyAccess=all",
            "User=deploy",
            "WorkingDirectory=/opt/joypos/current",
            "Environment=PWD=/opt/joypos/current",
            "ExecStart=/opt/joypos/current/bin/joypos",
            "ExecReload=/bin/kill -USR2 $MAINPID",
        ] {
            assert!(unit.lines().any(|l| l == line), "missing {line}:\n{unit}");
        }
    }
}
