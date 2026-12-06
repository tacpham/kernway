//! Declarative schema management (KEP-0009): one desired-state schema file, diffed
//! against each database and applied at startup.
//!
//! - [`model`](mod@model) — the schema model both sides are read into.
//! - [`diff`](mod@diff) — the changes between them, each safe or held back.
//! - [`sync`](mod@sync) — [`SchemaSync`], which resolves, plans and applies them under a lock.

pub mod diff;
pub mod model;
mod status;
pub mod sync;

pub use diff::{diff, is_widening, Change, Safety};
pub use model::{rename_hints, Column, ForeignKey, Index, SchemaModel, Table};
pub use status::{DbStatus, SchemaStatus};
pub use sync::{dump, Desired, Plan, Report, SchemaConn, SchemaSync, DEFAULT_SCRATCH_PREFIX, OWN_TABLES};
