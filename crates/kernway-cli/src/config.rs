//! `deploy.properties`: what to build and where it goes.
//!
//! ```properties
//! app.name    = joypos                 # release and service name
//! app.binary  = joypos                 # the cargo bin target
//! app.dir     = .                      # the project, relative to this file
//! app.include = static, db, crates/web/assets:static  # `from:to` renames in the release
//! app.port    = 8080                   # where the app listens on each host
//! app.check   = --check                # preflight arguments; empty: none
//! app.ready-path = /ready              # polled for `X-Release: <new id>`
//! app.keep    = 5                      # releases kept on each host
//! app.ready-timeout = 120              # seconds the new release has to answer
//!
//! # Build inside a container, for a Linux host from any machine:
//! build.docker-image = rust:1-bookworm
//! build.root = ..                      # mounted: must hold every path dependency
//! build.cache-volume    = kernway-build-joypos   # docker volume for target/
//! build.registry-volume = kernway-cargo-registry # docker volume for downloaded crates
//!
//! group.cloud.hosts    = deploy@localhost:2222
//! group.cloud.identity = ../kernway/tools/cloud-sim/.ssh/id_ed25519
//! group.cloud.dir      = /opt/joypos
//! group.cloud.known-hosts = .ssh/known_hosts    # optional: not ~/.ssh/known_hosts
//! ```

use std::path::PathBuf;

use kernway_config::Config;

pub const FILE: &str = "deploy.properties";

#[derive(Debug, Clone)]
pub struct Project {
    pub dir: PathBuf,
    pub name: String,
    pub binary: String,
    /// `(from, to)`: a path of the project, and where it goes in the release.
    pub include: Vec<(String, String)>,
    pub port: u16,
    pub check: Vec<String>,
    pub ready_path: String,
    pub keep: usize,
    pub ready_timeout: u64,
    pub docker_image: Option<String>,
    pub build_root: PathBuf,
    /// The directory the properties file is in.
    pub base: PathBuf,
    pub cache_volume: String,
    pub registry_volume: String,
    config: Config,
}

/// One host: `user@host[:port]` and how to reach it.
#[derive(Debug, Clone)]
pub struct Host {
    pub user_host: String,
    pub port: Option<u16>,
    pub identity: Option<PathBuf>,
    /// Own `known_hosts`, instead of the user's (a test VPS rebuilt with new keys).
    pub known_hosts: Option<PathBuf>,
    pub dir: String,
}

impl Project {
    /// `file`, else `deploy.properties` in the current directory.
    pub fn load(file: Option<&str>) -> Result<Self, String> {
        let file = match file {
            Some(f) => std::path::PathBuf::from(f),
            None => std::env::current_dir().map_err(|e| e.to_string())?.join(FILE),
        };
        let text = std::fs::read_to_string(&file).map_err(|e| format!("{}: {e}", file.display()))?;
        let here = std::fs::canonicalize(&file).map_err(|e| e.to_string())?;
        Self::parse(here.parent().unwrap_or(std::path::Path::new("/")).to_path_buf(), &text)
    }

    /// `base`: the directory the file is in; paths in it are relative to it.
    pub fn parse(base: PathBuf, text: &str) -> Result<Self, String> {
        let config = Config::builder().parse(text).build();
        let dir = base.join(config.get_str("app.dir").unwrap_or("."));
        let need = |key: &str| config.get_str(key).map(str::to_string).ok_or_else(|| format!("{FILE}: `{key}` is missing"));
        let name = need("app.name")?;
        let binary = config.get_str("app.binary").map_or_else(|| name.clone(), str::to_string);
        let list = |key: &str| -> Vec<String> { config.get_str(key).map(|v| v.split([',', ' ']).filter(|s| !s.is_empty()).map(str::to_string).collect()).unwrap_or_default() };
        let build_root = base.join(config.get_str("build.root").unwrap_or("."));
        let include = list("app.include")
            .into_iter()
            .map(|item: String| match item.split_once(':') {
                Some((from, to)) => (from.to_string(), to.to_string()),
                None => (item.clone(), item),
            })
            .collect();
        Ok(Self {
            include,
            check: list("app.check"),
            port: config.get("app.port").ok_or_else(|| format!("{FILE}: `app.port` is missing or not a port"))?,
            ready_path: config.get_str("app.ready-path").unwrap_or("/").to_string(),
            keep: config.get_or("app.keep", 5usize).max(2),
            ready_timeout: config.get_or("app.ready-timeout", 120u64),
            docker_image: config.get_str("build.docker-image").map(str::to_string),
            build_root,
            base,
            cache_volume: config.get_str("build.cache-volume").map_or_else(|| format!("kernway-build-{name}"), str::to_string),
            registry_volume: config.get_str("build.registry-volume").unwrap_or("kernway-cargo-registry").to_string(),
            name,
            binary,
            dir,
            config,
        })
    }

    /// Every host of `group`, in the order listed.
    pub fn hosts(&self, group: &str) -> Result<Vec<Host>, String> {
        let key = |k: &str| format!("group.{group}.{k}");
        let list = self.config.get_str(&key("hosts")).ok_or_else(|| format!("{FILE}: no group `{group}` (`{}`)", key("hosts")))?;
        let identity = self.config.get_str(&key("identity")).map(|p| self.base.join(p));
        let known_hosts = self.config.get_str(&key("known-hosts")).map(|p| self.base.join(p));
        let dir = self.config.get_str(&key("dir")).map_or_else(|| format!("/opt/{}", self.name), str::to_string);
        list.split([',', ' '])
            .filter(|s| !s.is_empty())
            .map(|spec| {
                let (user_host, port) = match spec.rsplit_once(':') {
                    Some((h, p)) => (h.to_string(), Some(p.parse().map_err(|_| format!("{spec}: bad port"))?)),
                    None => (spec.to_string(), None),
                };
                Ok(Host { user_host, port, identity: identity.clone(), known_hosts: known_hosts.clone(), dir: dir.clone() })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &str = "app.name = joypos\napp.port = 8080\napp.include = static, db,config\napp.check = --check\n\
        build.root = ..\ngroup.cloud.hosts = deploy@localhost:2222, root@10.0.0.5\ngroup.cloud.identity = keys/id\n";

    #[test]
    fn a_project_reads_its_app_and_groups() {
        let p = Project::parse(PathBuf::from("/p/joy"), TEXT).unwrap();
        assert_eq!((p.name.as_str(), p.binary.as_str(), p.port), ("joypos", "joypos", 8080));
        assert_eq!(p.include, [("static".into(), "static".into()), ("db".into(), "db".into()), ("config".into(), "config".into())]);
        assert_eq!(p.check, ["--check"]);
        assert_eq!(p.keep, 5);
        assert_eq!(p.build_root, PathBuf::from("/p/joy/.."));
        let hosts = p.hosts("cloud").unwrap();
        assert_eq!(hosts.len(), 2);
        assert_eq!((hosts[0].user_host.as_str(), hosts[0].port), ("deploy@localhost", Some(2222)));
        assert_eq!((hosts[1].user_host.as_str(), hosts[1].port), ("root@10.0.0.5", None));
        assert_eq!(hosts[0].dir, "/opt/joypos");
        assert_eq!(hosts[0].identity.as_deref(), Some(std::path::Path::new("/p/joy/keys/id")));
        assert!(p.hosts("edge").is_err());
    }

    #[test]
    fn the_project_and_includes_can_live_elsewhere() {
        let p = Project::parse(PathBuf::from("/k/sim"), "app.name = a\napp.port = 1\napp.dir = ../../app\napp.include = crates/a/static:static\ngroup.g.hosts = h\ngroup.g.identity = key\n").unwrap();
        assert_eq!(p.dir, PathBuf::from("/k/sim/../../app"));
        assert_eq!(p.include, [("crates/a/static".to_string(), "static".to_string())]);
        assert_eq!(p.hosts("g").unwrap()[0].identity.as_deref(), Some(std::path::Path::new("/k/sim/key")), "relative to the file");
    }

    #[test]
    fn a_missing_name_or_port_is_an_error() {
        assert!(Project::parse(PathBuf::from("/p"), "app.port = 1\n").is_err());
        assert!(Project::parse(PathBuf::from("/p"), "app.name = x\n").is_err());
    }
}
