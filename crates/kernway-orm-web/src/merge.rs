//! Save a record two people edited at once, keeping both edits where they do
//! not overlap ([`save_merged`]).
//!
//! The client sends what it loaded (`base`) and what the user made of it
//! (`mine`). The server loads the stored record, merges field by field
//! ([`kernway_web::merge::merge3`]) and saves. Only fields both sides changed to
//! different values come back as a `409` listing them — not every concurrent
//! save, as a bare version check does.

use kernway_orm_core::{Entity, OrmError, Repository};
use kernway_web::merge::{merge3, Conflict};
use kernway_web::Problem;
use serde::{de::DeserializeOwned, Serialize};

/// How many times a merge is redone when someone saves between our read and
/// our write (the version check catches it; the merge then starts again).
const ATTEMPTS: usize = 3;

/// Why [`save_merged`] did not save.
#[derive(Debug)]
pub enum MergeError<T> {
    /// Both sides changed these fields differently; nothing was saved.
    Conflicts {
        /// The record as stored now — what the client should show next to its edit.
        current: T,
        /// The fields to resolve, as JSON Pointers with both values.
        conflicts: Vec<Conflict>,
    },
    /// The record is gone, or the store failed.
    Orm(OrmError),
}

impl<T> From<OrmError> for MergeError<T> {
    fn from(e: OrmError) -> Self {
        MergeError::Orm(e)
    }
}

impl<T: Entity + Serialize> MergeError<T> {
    /// The contract's answer: `409` with `conflicts` (and the current `version`
    /// when the entity has one), `404` when the record is gone.
    #[must_use]
    pub fn problem(&self) -> Problem {
        match self {
            MergeError::Conflicts { current, conflicts } => {
                let version = T::version_field().and_then(|f| serde_json::to_value(current).ok()?.get(f)?.as_i64());
                let p = Problem::new(409, "Conflict").detail("someone else changed the same fields").with("conflicts", conflicts);
                match version {
                    Some(v) => p.with("version", v),
                    None => p,
                }
            }
            MergeError::Orm(OrmError::NotFound) => Problem::not_found("the record no longer exists"),
            MergeError::Orm(OrmError::VersionConflict { current }) => Problem::version_conflict(*current),
            MergeError::Orm(e) => Problem::internal(e.to_string()),
        }
    }
}

fn json<T: Serialize>(v: &T) -> Result<serde_json::Value, OrmError> {
    serde_json::to_value(v).map_err(|e| OrmError::TypeConversion(e.to_string()))
}

/// Save `mine`, edited from `base`, over whatever is stored now: both sides'
/// changes are kept, and only fields both changed differently are refused.
///
/// The write itself is still guarded by `#[version]` when the entity has one: a
/// save landing between our read and our write makes us merge again (up to
/// three times) rather than overwrite it. Without a version that window is open
/// — give the entity a `#[version]`.
pub async fn save_merged<T>(repo: &dyn Repository<T>, base: &T, mine: &T) -> Result<T, MergeError<T>>
where
    T: Entity + Serialize + DeserializeOwned,
{
    let (b, m) = (json(base)?, json(mine)?);
    let mut last = OrmError::VersionConflict { current: 0 };
    for _ in 0..ATTEMPTS {
        let current = repo.find_by_id(&mine.id()).await?.ok_or(OrmError::NotFound)?;
        let merged = merge3(&b, &m, &json(&current)?);
        if !merged.conflicts.is_empty() {
            return Err(MergeError::Conflicts { current, conflicts: merged.conflicts });
        }
        let entity: T = serde_json::from_value(merged.value).map_err(|e| OrmError::TypeConversion(e.to_string()))?;
        match repo.save(entity).await {
            Ok(saved) => return Ok(saved),
            Err(e @ OrmError::VersionConflict { .. }) => last = e,
            Err(e) => return Err(e.into()),
        }
    }
    Err(last.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kernway_orm_macro::entity;
    use kernway_orm_memory::InMemoryRepository;
    use serde::Deserialize;

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    #[entity(table = "customers")]
    struct Customer {
        #[id(strategy = "auto")]
        id: i64,
        name: String,
        phone: String,
        city: String,
        #[version]
        version: i64,
    }

    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        rt_core::Executor::new().unwrap().block_on(f).unwrap()
    }

    #[test]
    fn edits_to_different_fields_are_both_kept() {
        let repo = InMemoryRepository::<Customer>::new();
        let base = block_on(repo.save(Customer { id: 0, name: "An".into(), phone: "090".into(), city: "HCM".into(), version: 0 })).unwrap();
        // Someone else saves a new city first.
        block_on(repo.save(Customer { city: "HN".into(), ..base.clone() })).unwrap();
        // A bare save of my phone edit would be a version conflict; merged, it is not.
        let mine = Customer { phone: "091".into(), ..base.clone() };
        assert!(matches!(block_on(repo.save(mine.clone())), Err(OrmError::VersionConflict { .. })));
        let saved = block_on(save_merged(&repo, &base, &mine)).unwrap();
        assert_eq!((saved.phone.as_str(), saved.city.as_str(), saved.version), ("091", "HN", 2));
    }

    #[test]
    fn the_same_field_changed_twice_comes_back_as_a_conflict() {
        let repo = InMemoryRepository::<Customer>::new();
        let base = block_on(repo.save(Customer { id: 0, name: "An".into(), phone: "090".into(), city: "HCM".into(), version: 0 })).unwrap();
        block_on(repo.save(Customer { phone: "092".into(), ..base.clone() })).unwrap();
        let mine = Customer { phone: "091".into(), name: "Ân".into(), ..base.clone() };
        let err = block_on(save_merged(&repo, &base, &mine)).unwrap_err();
        let MergeError::Conflicts { current, conflicts } = &err else { panic!("{err:?}") };
        assert_eq!(current.phone, "092", "nothing saved");
        assert_eq!(conflicts.iter().map(|c| c.path.as_str()).collect::<Vec<_>>(), ["/phone"]);
        let p = serde_json::to_value(err.problem()).unwrap();
        assert_eq!((p["status"].clone(), p["version"].clone(), p["conflicts"][0]["theirs"].clone()), (409.into(), 1.into(), "092".into()));
        assert_eq!(block_on(repo.find_by_id(&base.id)).unwrap().unwrap().name, "An", "a conflict saves none of the edit");
        let gone = block_on(save_merged(&repo, &Customer { id: 99, ..base.clone() }, &Customer { id: 99, ..mine.clone() })).unwrap_err();
        assert_eq!(gone.problem().status, 404);
    }
}
