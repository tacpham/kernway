# Hot Reload Reference

| | |
|---|---|
| Command | `kernway dev [--bin <name>] [-- <app args>]` |
| Turns development mode on | `KW_DEV=1` (set by `kernway dev`) |
| Release id in development | `KW_RELEASE=dev` |
| Reload stream | `GET /__kernway/reload` — SSE: `hello` (process id), `reload` |
| Reload script | `GET /__kernway/reload.js`, added before `</body>` of HTML responses |
| Static files | `no-cache` + ETag, `/r/<release>/…` included |
| Dev binary | `target/kernway/dev/<app>` |
| Rebuild + handover on | any change in a local package except browser files (`js css json png …` outside `src/`) |
| New process without a new binary on | `.sql .properties .yaml .yml .env`, `*.toml` other than `Cargo.toml` |
| Handover timeout | `server.upgrade.ready_timeout` (default 60 s) |

## See also

- [Guide: Hot Reload](../guides/hot-reload.md)
- [Deployment](../guides/deployment.md)
