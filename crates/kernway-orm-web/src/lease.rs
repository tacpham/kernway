//! Edit leases: "Bình is editing this order" — one person at a time holds a
//! record for editing, for a while, and others are told who.
//!
//! A version check or a merge settles a conflict *after* two people edited;
//! a lease avoids the wasted edit by saying so up front. It expires on its own
//! (a closed tab, a dead tablet), and the holder renews it while the form is
//! open. It is advice, not a lock on the data: saving is still guarded by
//! `#[version]`, so an edit made after a lease lapsed and was taken over is
//! still caught.
//!
//! The lease is a row of [`EditLease`] in any backend with
//! [`Repository::insert`] and [`QueryBuilder::update_all`] (SQL, MongoDB,
//! memory). Each step is one atomic statement — take over an expired lease,
//! renew your own, or insert a new one, which the primary key lets exactly one
//! of several racing editors win.
//!
//! ```rust,ignore
//! let leases = db.repository::<EditLease>();   // table kernway_edit_lease
//! match lease::acquire(&*leases, "order:42", &user.id, Duration::from_secs(120)).await? {
//!     Lease::Granted { expires_at } => { /* open the form; renew every minute */ }
//!     Lease::HeldBy { holder, expires_at } => return Err(lease::held_problem(&holder, expires_at)),
//! }
//! ```
//!
//! [`QueryBuilder::update_all`]: kernway_orm_core::QueryBuilder::update_all

use std::time::Duration;

use kernway_orm_core::{Assign, OrmError, Repository};
use kernway_orm_macro::entity;
use kernway_web::Problem;
use serde::{Deserialize, Serialize};

/// One lease: who holds `resource` until when. Table `kernway_edit_lease`;
/// create it as for any entity (`create_table_sql`, a migration).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[entity(table = "kernway_edit_lease")]
pub struct EditLease {
    /// What is held, named by the app: `order:42`.
    #[id(strategy = "manual")]
    pub resource: String,
    /// Who holds it: a user id, or user and device.
    pub holder: String,
    /// When it lapses, Unix milliseconds.
    pub expires_at: i64,
}

/// The answer to [`acquire`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lease {
    /// You hold it until `expires_at` (Unix ms): renew before then.
    Granted {
        /// When it lapses unless renewed.
        expires_at: i64,
    },
    /// Someone else does.
    HeldBy {
        /// Who.
        holder: String,
        /// Until when (Unix ms), unless they renew it.
        expires_at: i64,
    },
}

fn now_ms() -> i64 {
    i64::try_from(kernway_core::time::now_millis()).unwrap_or(i64::MAX)
}

/// Take `resource` for `holder` for `ttl`, or renew it if `holder` has it.
/// An expired lease is taken over; a live one held by someone else is
/// [`Lease::HeldBy`].
pub async fn acquire(repo: &dyn Repository<EditLease>, resource: &str, holder: &str, ttl: Duration) -> Result<Lease, OrmError> {
    acquire_at(repo, resource, holder, now_ms(), ttl).await
}

async fn acquire_at(repo: &dyn Repository<EditLease>, resource: &str, holder: &str, now: i64, ttl: Duration) -> Result<Lease, OrmError> {
    let expires_at = now.saturating_add(i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX));
    let set = || vec![Assign::Set("holder", holder.to_string()), Assign::Set("expires_at", expires_at.to_string())];
    // A racing editor can win between our steps; three rounds settle it.
    for _ in 0..3 {
        // Mine already: renew.
        if repo.query().filter_eq("resource", resource).filter_eq("holder", holder).update_all(set()).await? > 0 {
            return Ok(Lease::Granted { expires_at });
        }
        // Lapsed: take it over.
        if repo.query().filter_eq("resource", resource).filter_lte("expires_at", &now.to_string()).update_all(set()).await? > 0 {
            return Ok(Lease::Granted { expires_at });
        }
        // Nobody's: the key lets one insert win.
        match repo.insert(EditLease { resource: resource.to_string(), holder: holder.to_string(), expires_at }).await {
            Ok(_) => return Ok(Lease::Granted { expires_at }),
            Err(OrmError::UniqueViolation { .. }) => {}
            Err(e) => return Err(e),
        }
        if let Some(l) = repo.find_by_id(&resource.to_string()).await? {
            if l.holder != holder && l.expires_at > now {
                return Ok(Lease::HeldBy { holder: l.holder, expires_at: l.expires_at });
            }
        }
    }
    Err(OrmError::Query(format!("lease on {resource}: still contended after three rounds")))
}

/// Give `resource` up, if `holder` has it. `false` when it was not theirs
/// (taken over after it lapsed, or never held).
pub async fn release(repo: &dyn Repository<EditLease>, resource: &str, holder: &str) -> Result<bool, OrmError> {
    let n = repo.query().filter_eq("resource", resource).filter_eq("holder", holder).update_all(vec![Assign::Set("expires_at", "0".into())]).await?;
    Ok(n > 0)
}

/// Who holds `resource` right now, if anyone.
pub async fn holder(repo: &dyn Repository<EditLease>, resource: &str) -> Result<Option<EditLease>, OrmError> {
    let now = now_ms();
    Ok(repo.find_by_id(&resource.to_string()).await?.filter(|l| l.expires_at > now))
}

/// `423 Locked`: someone else is editing; `holder` and `expiresAt` say who and
/// until when.
#[must_use]
pub fn held_problem(holder: &str, expires_at: i64) -> Problem {
    Problem::new(423, "Locked").detail("someone else is editing this record").with("holder", holder).with("expiresAt", expires_at)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kernway_orm_memory::InMemoryRepository;

    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        rt_core::Executor::new().unwrap().block_on(f).unwrap()
    }

    #[test]
    fn one_holder_at_a_time_until_it_lapses() {
        let repo = InMemoryRepository::<EditLease>::new();
        let min = Duration::from_secs(60);
        let at = |who: &str, now: i64| block_on(acquire_at(&repo, "order:42", who, now, min)).unwrap();
        assert_eq!(at("an", 1_000), Lease::Granted { expires_at: 61_000 });
        assert_eq!(at("binh", 2_000), Lease::HeldBy { holder: "an".into(), expires_at: 61_000 });
        assert_eq!(at("an", 30_000), Lease::Granted { expires_at: 90_000 }, "renewed");
        assert_eq!(at("binh", 90_000), Lease::Granted { expires_at: 150_000 }, "lapsed: taken over");
        assert!(!block_on(release(&repo, "order:42", "an")).unwrap(), "an's lease is gone");
        assert!(block_on(release(&repo, "order:42", "binh")).unwrap());
        assert_eq!(at("an", 91_000), Lease::Granted { expires_at: 151_000 }, "released: free at once");
        assert_eq!(at("chi", 91_000), Lease::HeldBy { holder: "an".into(), expires_at: 151_000 });
        assert_eq!(held_problem("an", 151_000).status, 423);
        assert_eq!(block_on(holder(&repo, "order:7")).unwrap(), None);
    }
}
