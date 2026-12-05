# cloud-sim — a VPS in a container, to try a deploy on

A Debian host with systemd as PID 1 and sshd, plus the MySQL it talks to:
what `kernway deploy` (KEP-0016) meets on a real cloud machine. Not for
production.

```sh
tools/cloud-sim/up.sh                          # build, start, write /opt/joypos/shared/env
cargo build --release -p kernway-cli
cd tools/cloud-sim
../../target/release/kernway -f joypos.properties deploy sim
../../target/release/kernway -f joypos.properties releases sim
../../target/release/kernway -f joypos.properties rollback sim
tools/cloud-sim/down.sh [--all]                # containers, network, DB volume, image (--all: build cache too)
```

- SSH: `ssh -i tools/cloud-sim/.ssh/id_ed25519 -p 2222 deploy@localhost`
  (the key is made on first `up.sh`; `.ssh/` is gitignored).
- Web: `http://<shop-slug>.joypos.localhost:8088` — `*.localhost` resolves to
  this machine in browsers; the platform console is on
  `http://joypos.localhost:8088/console` (`admin@joypos.us`, password
  `cloudsim-admin`, set in `up.sh`).
- joy-pos builds in `rust:1-bookworm` with `../../..` mounted (it depends on
  kernway by path); its target dir is the `kw-joypos-target` volume.
