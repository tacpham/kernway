## What and why

<!-- One paragraph: what changes, and the problem it solves. -->

## Checklist

- [ ] `cargo clippy --workspace --all-features --all-targets -- -D warnings` is clean.
- [ ] Tests cover the change; a fix comes with a test that fails without it.
- [ ] A new `Mutex` / `RwLock` / shared atomic in a framework crate's non-test code is
      either off the request path (say why in a comment next to it) or uses
      `rt_core::state` instead — see [KEP-0010](../docs/kep/0010-shard-local-state.md).
- [ ] A decision that is hard to reverse has a KEP ([when you need one](../docs/kep/README.md)).
