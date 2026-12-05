//! `kernway` — build a release, deploy it, roll it back (KEP-0016).
//!
//! ```text
//! kernway build                      package target/kernway/<app>-<release>.tar.gz
//! kernway deploy <group> [tarball]   put it on every host of <group>, hand over (KEP-0015)
//! kernway rollback <group>           the previous release, same handover
//! kernway releases <group>           what each host holds, and which is current
//! ```
//!
//! Everything is read from `deploy.properties` in the current directory
//! (see [`config::Project`]).

mod build;
mod config;
mod deploy;
mod remote;

use std::process::ExitCode;

const USAGE: &str = "usage: kernway [-f deploy.properties] <command>
  kernway build
  kernway deploy <group> [path/to/release.tar.gz]
  kernway rollback <group>
  kernway releases <group>

Reads deploy.properties in the current directory, or the file -f names (KEP-0016).";

fn main() -> ExitCode {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let file = match args.iter().position(|a| a == "-f") {
        Some(i) if i + 1 < args.len() => {
            let f = args.remove(i + 1);
            args.remove(i);
            Some(f)
        }
        _ => None,
    };
    let load = || config::Project::load(file.as_deref());
    let result = match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["build"] => load().and_then(|p| build::run(&p).map(|_| ())),
        ["deploy", group] => load().and_then(|p| deploy::deploy(&p, group, None)),
        ["deploy", group, tarball] => load().and_then(|p| deploy::deploy(&p, group, Some(tarball))),
        ["rollback", group] => load().and_then(|p| deploy::rollback(&p, group)),
        ["releases", group] => load().and_then(|p| deploy::releases(&p, group)),
        ["-h" | "--help" | "help"] => {
            println!("{USAGE}");
            Ok(())
        }
        _ => Err(USAGE.to_string()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("kernway: {e}");
            ExitCode::FAILURE
        }
    }
}
