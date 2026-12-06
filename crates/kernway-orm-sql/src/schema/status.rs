//! Where each database stands after its last schema sync ([KEP-0009]): in
//! sync, some changes held back, or the sync failed — so a monitor (a
//! readiness check, the dev dashboard) sees a tenant stuck behind.
//!
//! ```rust,ignore
//! let status = SchemaStatus::new();
//! for tenant in tenants {
//!     status.record(&tenant.slug, &sync.apply(&desired, &tenant.connect()).await);
//! }
//! let s = status.clone();
//! app.readiness_check("schema", move || { let s = s.clone(); async move { s.check() } })
//!    .dev_panel("schema", "Schema", status.dev_panel());   // feature `dev-panel`
//! ```
//!
//! [KEP-0009]: https://github.com/tacpham/kernway/blob/main/docs/kep/0009-declarative-schema.md

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::SystemTime;

use kernway_orm_core::OrmError;

use super::sync::Report;

/// One database's state after its last sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DbStatus {
    /// Matches the schema file: nothing held back. `applied` is what the last
    /// sync changed (empty when it was already up to date).
    InSync {
        /// Keys of the changes the last sync applied.
        applied: Vec<String>,
    },
    /// Running, but changes are held back until an operator allows them.
    HeldBack {
        /// Keys of the changes applied anyway.
        applied: Vec<String>,
        /// Each held change's key and why it was held.
        held: Vec<(String, String)>,
    },
    /// The last sync failed: the schema is not what the code expects.
    Failed {
        /// The error.
        error: String,
    },
}

impl DbStatus {
    /// A short word for dashboards: `in sync`, `held back`, `failed`.
    #[must_use]
    pub fn label(&self) -> &'static str {
        match self {
            DbStatus::InSync { .. } => "in sync",
            DbStatus::HeldBack { .. } => "held back",
            DbStatus::Failed { .. } => "failed",
        }
    }
}

/// The last sync result of every database, by name. Cheap to clone (shared);
/// `Send + Sync`, so one instance serves every shard.
#[derive(Debug, Clone, Default)]
pub struct SchemaStatus {
    // A Mutex, not per-shard state: written once per database per sync (at
    // startup, or a periodic re-sync) and read by a probe — never on a hot path.
    databases: Arc<Mutex<BTreeMap<String, (DbStatus, SystemTime)>>>,
}

impl SchemaStatus {
    /// No database recorded yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Record what [`SchemaSync::apply`](super::SchemaSync::apply) returned for
    /// `database`, replacing its previous state.
    pub fn record(&self, database: &str, result: &Result<Report, OrmError>) {
        let status = match result {
            Err(e) => DbStatus::Failed { error: e.to_string() },
            Ok(report) => {
                let applied = report.applied.iter().map(super::Change::key).collect();
                if report.held.is_empty() {
                    DbStatus::InSync { applied }
                } else {
                    let held = report.held.iter().map(|(c, why)| (c.key(), (*why).to_string())).collect();
                    DbStatus::HeldBack { applied, held }
                }
            }
        };
        self.lock().insert(database.to_string(), (status, SystemTime::now()));
    }

    /// Forget `database` (a tenant removed).
    pub fn forget(&self, database: &str) {
        self.lock().remove(database);
    }

    /// Every recorded database, by name, with its state and when it was recorded.
    #[must_use]
    pub fn databases(&self) -> Vec<(String, DbStatus, SystemTime)> {
        self.lock().iter().map(|(name, (status, at))| (name.clone(), status.clone(), *at)).collect()
    }

    /// `Ok` unless a database's last sync failed — a readiness check: an
    /// instance whose schema is not what its code expects should not take
    /// traffic. Held-back changes do not fail it: the database still has
    /// everything the code needs, only not the destructive part.
    pub fn check(&self) -> Result<(), String> {
        let failed: Vec<String> = self
            .lock()
            .iter()
            .filter_map(|(name, (status, _))| match status {
                DbStatus::Failed { error } => Some(format!("{name}: {error}")),
                _ => None,
            })
            .collect();
        if failed.is_empty() {
            Ok(())
        } else {
            Err(format!("schema sync failed for {}", failed.join("; ")))
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, (DbStatus, SystemTime)>> {
        self.databases.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A handler for `AppBuilder::dev_panel` (feature `dev-panel`): every
    /// database, its state, what was applied and what is held back and why.
    #[cfg(feature = "dev-panel")]
    pub fn dev_panel(
        &self,
    ) -> impl Fn(kernway_core::request::Request) -> std::pin::Pin<Box<dyn std::future::Future<Output = kernway_core::response::Response>>>
           + Send
           + Sync
           + 'static {
        let status = self.clone();
        move |_req| {
            let page = status.dev_page();
            Box::pin(async move { page })
        }
    }

    #[cfg(feature = "dev-panel")]
    fn dev_page(&self) -> kernway_core::response::Response {
        use kernway_core::dev_page::{escape, page};
        let databases = self.databases();
        let mut body = String::new();
        if databases.is_empty() {
            body.push_str("<p>No database synced yet.</p>");
        } else {
            body.push_str("<table><tr><th>Database</th><th>State</th><th>Applied</th><th>Held back</th><th>Error</th><th>When</th></tr>");
            for (name, status, at) in &databases {
                let ago = at.elapsed().map_or_else(|_| "now".to_string(), |d| format!("{} s ago", d.as_secs()));
                let (applied, held, error) = match status {
                    DbStatus::InSync { applied } => (applied.join(", "), String::new(), String::new()),
                    DbStatus::HeldBack { applied, held } => (
                        applied.join(", "),
                        held.iter().map(|(key, why)| format!("{key} ({why})")).collect::<Vec<_>>().join(", "),
                        String::new(),
                    ),
                    DbStatus::Failed { error } => (String::new(), String::new(), error.clone()),
                };
                body.push_str(&format!(
                    "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                    escape(name),
                    status.label(),
                    escape(&applied),
                    escape(&held),
                    escape(&error),
                    ago
                ));
            }
            body.push_str("</table><p>Held-back changes run once allowed: <code>kernway.schema.allow-destructive</code>.</p>");
        }
        page("Schema", &body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Change;

    fn drop_column() -> Change {
        Change::DropColumn { table: "orders".into(), column: "legacy".into() }
    }

    #[test]
    fn records_each_database_and_fails_the_check_only_on_a_failed_sync() {
        let status = SchemaStatus::new();
        status.record("acme", &Ok(Report::default()));
        status.record("globex", &Ok(Report { applied: Vec::new(), held: vec![(drop_column(), "drops data")] }));
        assert_eq!(status.check(), Ok(()), "held back is not down");
        status.record("initech", &Err(OrmError::Query("syntax error".into())));
        let err = status.check().unwrap_err();
        assert!(err.contains("initech: ") && err.contains("syntax error"), "{err}");
        let names: Vec<_> = status.databases().into_iter().map(|(n, s, _)| (n, s.label())).collect();
        assert_eq!(names, [("acme".into(), "in sync"), ("globex".into(), "held back"), ("initech".into(), "failed")]);
        // A later successful sync clears the failure.
        status.record("initech", &Ok(Report::default()));
        assert_eq!(status.check(), Ok(()));
        status.forget("globex");
        assert_eq!(status.databases().len(), 2);
    }

    #[cfg(feature = "dev-panel")]
    #[test]
    fn the_dev_page_shows_held_changes_and_errors() {
        let status = SchemaStatus::new();
        status.record("globex", &Ok(Report { applied: Vec::new(), held: vec![(drop_column(), "drops data")] }));
        status.record("initech", &Err(OrmError::Query("<bad>".into())));
        let page = String::from_utf8(status.dev_page().body_bytes().to_vec()).unwrap();
        assert!(page.contains("drop-column:orders.legacy (drops data)"), "{page}");
        assert!(page.contains("&lt;bad&gt;"), "escaped: {page}");
    }
}
