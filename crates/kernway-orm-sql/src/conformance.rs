//! The conformance suite: the behaviour every SQL backend must show against a
//! live database. A driver crate provides a [`Harness`] and calls
//! [`run_all`] from an integration test; a backend that fails any scenario
//! does not conform.
//!
//! Each scenario drops and recreates its own `conf_*` table, so the suite can
//! run repeatedly against a scratch database. Where databases legitimately
//! differ, the suite asks the dialect (e.g. Oracle stores `''` as NULL).

#![allow(missing_docs)]

use kernway_orm_core::{
    entity::Entity, error::OrmError, query::{AggregateFn, Assign}, spec::Spec, transaction::{Transaction, TransactionalDriver},
    Driver, SqlDialect,
};
use crate::{col, params, Agg, Cmp, Param, SqlConnect, SqlDb, Value};
use kernway_orm_macro::entity;
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::ops::Deref;

/// How the suite reaches one backend.
pub trait Harness: Clone + Send + Sync + 'static {
    /// The pool connector of the backend.
    type Connect: SqlConnect;
    /// The driver under test (a [`SqlDb`] wrapper).
    type Driver: Driver + TransactionalDriver<Tx = crate::SqlTx<Self::Connect>> + Deref<Target = SqlDb<Self::Connect>> + 'static;
    /// Open a driver (on the current executor).
    fn connect(&self) -> impl Future<Output = Self::Driver>;
    /// Run one raw statement (DDL).
    fn exec<'a>(&'a self, db: &'a Self::Driver, sql: &'a str) -> impl Future<Output = Result<(), OrmError>> + 'a;
    /// The backend's dialect.
    fn dialect(&self) -> &'static dyn SqlDialect;
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[entity(table = "conf_items")]
pub struct Item {
    #[id(strategy = "auto")]
    pub id: i64,
    pub name: String,
    pub qty: i64,
    pub price: f64,
    pub active: bool,
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[entity(table = "conf_docs")]
pub struct Doc {
    #[id(strategy = "auto")]
    pub id: i64,
    pub title: String,
    #[version]
    pub version: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[entity(table = "conf_files")]
pub struct File {
    #[id(strategy = "auto")]
    pub id: i64,
    pub body: String,
    pub data: Vec<u8>,
    pub thumb: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[entity(table = "conf_members")]
pub struct Member {
    #[id(strategy = "manual")]
    pub code: String,
    #[column(unique)]
    pub email: String,
    pub level: i32,
}

/// A projection of hand-written SQL, mapped by column name.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[entity(table = "conf_item_totals")]
pub struct ItemTotal {
    #[id(strategy = "manual")]
    pub active: bool,
    pub n: i64,
    pub total: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[entity(table = "conf_wallets")]
pub struct Wallet {
    #[id(strategy = "auto")]
    pub id: i64,
    pub balance: i64,
}

/// Joined to [`Item`] by `item_id`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[entity(table = "conf_tags")]
pub struct Tag {
    #[id(strategy = "auto")]
    pub id: i64,
    pub item_id: i64,
    pub label: String,
}

/// Optional and narrow numeric columns (`Option<i64>` once decoded as text).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[entity(table = "conf_optionals")]
pub struct Optionals {
    #[id(strategy = "auto")]
    pub id: i64,
    pub small: i32,
    pub maybe_i64: Option<i64>,
    pub maybe_i32: Option<i32>,
    pub maybe_f64: Option<f64>,
    pub maybe_bool: Option<bool>,
    pub maybe_text: Option<String>,
}

fn block<F: Future<Output = ()>>(f: F) {
    rt_core::Executor::new().expect("executor").block_on(f).expect("executor run");
}

async fn fresh_table<T: Entity, H: Harness>(h: &H, db: &H::Driver) {
    let d = h.dialect();
    let _ = h.exec(db, &format!("DROP TABLE {}", d.quote_identifier(T::table_name()))).await;
    h.exec(db, &d.create_table_sql(T::table_name(), T::columns()))
        .await
        .unwrap_or_else(|e| panic!("create {}: {e}", T::table_name()));
}

fn item(name: &str, qty: i64, price: f64, active: bool, note: Option<&str>) -> Item {
    Item { id: 0, name: name.into(), qty, price, active, note: note.map(String::from) }
}

/// Run every scenario; panics with the scenario name on the first failure.
pub fn run_all<H: Harness>(h: H) {
    for (name, scenario) in [
        ("crud", crud::<H> as fn(H)),
        ("values", values::<H>),
        ("batch", batch::<H>),
        ("query_builder", query_builder::<H>),
        ("binary_and_long_text", binary_and_long_text::<H>),
        ("raw_binary_values", raw_binary_values::<H>),
        ("unique_violation", unique_violation::<H>),
        ("optimistic_versions", optimistic_versions::<H>),
        ("atomic_updates", atomic_updates::<H>),
        ("transactions", transactions::<H>),
        ("row_lock_no_lost_update", row_lock_no_lost_update::<H>),
        ("raw_sql", raw_sql::<H>),
        ("select_joins_and_aggregates", select_joins_and_aggregates::<H>),
        ("execute_many_failure_semantics", execute_many_failure_semantics::<H>),
        ("server_cursors", server_cursors::<H>),
        ("cancelled_transactions_leave_the_pool_clean", cancelled_transactions_leave_the_pool_clean::<H>),
        ("connections_are_reused", connections_are_reused::<H>),
        ("optional_and_narrow_columns", optional_and_narrow_columns::<H>),
        ("many_parameters", many_parameters::<H>),
        ("failed_statements_leave_connections_usable", failed_statements_leave_connections_usable::<H>),
        ("one_pool_many_concurrent_tasks", one_pool_many_concurrent_tasks::<H>),
    ] {
        eprintln!("conformance: {name}");
        scenario(h.clone());
    }
}

/// `update_all`: a conditional, atomic change — the stock that cannot go negative.
fn atomic_updates<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        let gel = repo.save(item("gel", 5, 2.5, true, Some("x"))).await.unwrap();
        let other = repo.save(item("other", 5, 1.0, true, None)).await.unwrap();
        let id = gel.id.to_string();
        let sell = |n: i64| {
            let (repo, id) = (&repo, id.clone());
            async move {
                repo.query().filter_eq("id", &id).filter_gte("qty", &n.to_string()).update_all(vec![Assign::Add("qty", -n)]).await.unwrap()
            }
        };
        assert_eq!(sell(2).await, 1);
        assert_eq!(sell(2).await, 1);
        assert_eq!(sell(2).await, 0, "only 1 left: the condition refuses, nothing changes");
        assert_eq!(repo.find_by_id(&gel.id).await.unwrap().unwrap().qty, 1);
        assert_eq!(repo.find_by_id(&other.id).await.unwrap().unwrap().qty, 5, "the filter bounds the update");

        // Set, null and float arithmetic in one statement.
        let n = repo
            .query()
            .filter_eq("name", "gel")
            .update_all(vec![Assign::Set("active", "false".into()), Assign::SetNull("note"), Assign::AddFloat("price", 0.25)])
            .await
            .unwrap();
        assert_eq!(n, 1);
        let now = repo.find_by_id(&gel.id).await.unwrap().unwrap();
        assert_eq!((now.active, now.note, now.price), (false, None, 2.75));
        // Everything matching, at once.
        assert_eq!(repo.query().update_all(vec![Assign::Add("qty", 10)]).await.unwrap(), 2);
        assert_eq!(repo.find_by_id(&other.id).await.unwrap().unwrap().qty, 15);

        // insert: a new record, never an update.
        let fresh = repo.insert(item("inserted", 1, 0.0, true, None)).await.unwrap();
        assert!(fresh.id > 0, "a generated key, as save gives");
        assert!(matches!(repo.insert(fresh.clone()).await, Err(OrmError::Query(_))), "a stored record (it has its key) is saved, not inserted");
        repo.delete_by_id(&fresh.id).await.unwrap();
        fresh_table::<Member, H>(&h, &db).await;
        let members = db.repository::<Member>();
        let ann = Member { code: "A1".into(), email: "ann@x".into(), level: 1 };
        members.insert(ann.clone()).await.unwrap();
        let dup = members.insert(Member { email: "other@x".into(), level: 9, ..ann.clone() }).await;
        assert!(matches!(dup, Err(OrmError::UniqueViolation { .. })), "{dup:?}");
        assert_eq!(members.find_by_id(&"A1".to_string()).await.unwrap(), Some(ann), "the existing record is untouched");

        // Refusals: the key, an unknown field, nothing to do.
        for bad in [vec![Assign::Set("id", "9".into())], vec![Assign::Add("no_such", 1)], vec![]] {
            assert!(repo.query().update_all(bad.clone()).await.is_err(), "{bad:?}");
        }

        // Many sellers at once, more demand than stock: exactly the stock is sold.
        let stocked = repo.save(item("last-ones", 6, 0.0, true, None)).await.unwrap();
        let sold = std::rc::Rc::new(std::cell::Cell::new(0u64));
        let finished = std::rc::Rc::new(std::cell::Cell::new(0));
        for _ in 0..10 {
            let (db, sold, finished, id) = (db.deref().clone(), sold.clone(), finished.clone(), stocked.id.to_string());
            rt_core::spawn(async move {
                let n = db.repository::<Item>().query().filter_eq("id", &id).filter_gte("qty", "1").update_all(vec![Assign::Add("qty", -1)]).await.unwrap();
                sold.set(sold.get() + n);
                finished.set(finished.get() + 1);
            });
        }
        let by = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while finished.get() < 10 && std::time::Instant::now() < by {
            rt_core::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(finished.get(), 10);
        assert_eq!(sold.get(), 6, "no oversell");
        assert_eq!(repo.find_by_id(&stocked.id).await.unwrap().unwrap().qty, 0);

        // A #[version]ed record: the update bumps it, so a form opened before is stale.
        fresh_table::<Doc, H>(&h, &db).await;
        let docs = db.repository::<Doc>();
        let opened = docs.save(Doc { id: 0, title: "a".into(), version: 0 }).await.unwrap();
        docs.query().filter_eq("id", &opened.id.to_string()).update_all(vec![Assign::Set("title", "b".into())]).await.unwrap();
        assert_eq!(docs.find_by_id(&opened.id).await.unwrap().unwrap().version, 1);
        assert!(matches!(docs.save(opened).await, Err(OrmError::VersionConflict { current: 1 })));
        assert!(docs.query().update_all(vec![Assign::Add("version", 5)]).await.is_err(), "the version is the ORM's");
    });
}

fn optimistic_versions<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Doc, H>(&h, &db).await;
        let repo = db.repository::<Doc>();
        let read = repo.save(Doc { id: 0, title: "draft".into(), version: 0 }).await.unwrap();
        let mine = repo.save(Doc { title: "mine".into(), ..read.clone() }).await.unwrap();
        assert_eq!(mine.version, 1, "an update bumps the version");
        assert_eq!(repo.find_by_id(&read.id).await.unwrap().unwrap(), mine, "and stores it");
        // A second writer still holding version 0 must not overwrite "mine".
        let theirs = repo.save(Doc { title: "theirs".into(), ..read.clone() }).await;
        assert!(matches!(theirs, Err(OrmError::VersionConflict { current: 1 })), "{theirs:?}");
        assert_eq!(repo.find_by_id(&read.id).await.unwrap().unwrap().title, "mine");
        let gone = repo.save(Doc { id: read.id + 1000, title: "x".into(), version: 0 }).await;
        assert!(matches!(gone, Err(OrmError::NotFound)), "{gone:?}");
        let stale = repo.delete_versioned(&read.id, 0).await;
        assert!(matches!(stale, Err(OrmError::VersionConflict { current: 1 })), "{stale:?}");
        repo.delete_versioned(&read.id, 1).await.unwrap();
        assert!(repo.find_by_id(&read.id).await.unwrap().is_none());
        assert!(matches!(repo.delete_versioned(&read.id, 1).await, Err(OrmError::NotFound)));
    });
}

fn crud<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        let a = repo.save(item("alpha", 3, 9.5, true, Some("first"))).await.unwrap();
        assert!(a.id > 0, "a generated key is assigned");
        assert_eq!(repo.find_by_id(&a.id).await.unwrap().as_ref(), Some(&a));
        let b = repo.save(item("beta", 5, 1.25, false, None)).await.unwrap();
        assert_ne!(a.id, b.id);
        let updated = repo.save(Item { qty: 30, note: None, ..a.clone() }).await.unwrap();
        assert_eq!(repo.find_by_id(&a.id).await.unwrap(), Some(updated));
        assert_eq!(repo.count().await.unwrap(), 2);
        assert!(repo.exists_by_id(&b.id).await.unwrap());
        repo.delete_by_id(&b.id).await.unwrap();
        assert!(!repo.exists_by_id(&b.id).await.unwrap());
        assert_eq!(repo.find_by_id(&b.id).await.unwrap(), None);
        assert_eq!(repo.find_all().await.unwrap().len(), 1);
    });
}

fn values<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        let cases = [
            item("i64 max", i64::MAX, 0.0, true, None),
            item("i64 min", i64::MIN, -0.0, false, None),
            item("zero", 0, 1e-300, true, Some("x")),
            item("float", -42, -2.25, false, Some("y")),
            item("big float", 1, 1.7976931348623157e308, true, None),
            item("Việt Nam ✓ 😀", 7, 3.5, true, Some("ghi chú tiếng Việt 😀")),
            item("quote ' and \\ backslash", 1, 0.5, false, Some("a'b\"c")),
            item("", 2, 0.0, true, Some("")),
        ];
        for c in cases {
            let saved = repo.save(c.clone()).await.unwrap_or_else(|e| panic!("save {:?}: {e}", c.name));
            let got = repo.find_by_id(&saved.id).await.unwrap().unwrap();
            let mut want = Item { id: saved.id, ..c };
            if h.dialect().empty_string_is_null() && want.note.as_deref() == Some("") {
                want.note = None; // Oracle: '' is NULL
            }
            assert_eq!(got, want, "value round trip");
        }
    });
}

fn batch<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        let rows: Vec<Item> = (0..50).map(|i| item(&format!("n{i:02}"), i, f64::from(i as i32) / 2.0, i % 2 == 0, None)).collect();
        let saved = repo.save_all(rows.clone()).await.unwrap();
        assert_eq!(saved.len(), 50);
        let mut ids: Vec<i64> = saved.iter().map(|s| s.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 50, "distinct generated keys");
        for (s, r) in saved.iter().zip(&rows) {
            assert_eq!(Item { id: s.id, ..r.clone() }, *s, "returned in input order with data");
        }
        let some: Vec<i64> = saved.iter().step_by(10).map(|s| s.id).collect();
        let found = repo.find_all_by_ids(&some).await.unwrap();
        assert_eq!(found.len(), some.len());
        repo.delete_all_by_ids(&some).await.unwrap();
        assert_eq!(repo.count().await.unwrap(), 45);
        assert!(repo.find_all_by_ids(&[]).await.unwrap().is_empty());
    });
}

fn query_builder<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        for i in 1..=20i64 {
            let note = if i % 4 == 0 { None } else { Some(format!("note {i}")) };
            repo.save(Item { id: 0, name: format!("item-{i:02}"), qty: i, price: i as f64 * 1.5, active: i % 2 == 0, note }).await.unwrap();
        }
        let names = |v: Vec<Item>| v.into_iter().map(|i| i.qty).collect::<Vec<_>>();
        assert_eq!(names(repo.query().filter_eq("qty", "7").fetch_all().await.unwrap()), [7]);
        assert_eq!(repo.query().filter_ne("qty", "7").fetch_count().await.unwrap(), 19);
        assert_eq!(repo.query().filter_gt("qty", "17").order_by_asc("qty").fetch_all().await.map(names).unwrap(), [18, 19, 20]);
        assert_eq!(repo.query().filter_lt("qty", "3").order_by_asc("qty").fetch_all().await.map(names).unwrap(), [1, 2]);
        assert_eq!(repo.query().filter_gte("qty", "19").fetch_count().await.unwrap(), 2);
        assert_eq!(repo.query().filter_lte("qty", "2").fetch_count().await.unwrap(), 2);
        assert_eq!(repo.query().filter_like("name", "item-1%").fetch_count().await.unwrap(), 10);
        assert_eq!(
            repo.query().filter_in("qty", vec!["2".into(), "4".into(), "99".into()]).order_by_desc("qty").fetch_all().await.map(names).unwrap(),
            [4, 2]
        );
        assert_eq!(repo.query().filter_in("qty", vec![]).fetch_count().await.unwrap(), 0, "empty IN matches nothing");
        assert_eq!(repo.query().filter_between("qty", "5", "8").fetch_count().await.unwrap(), 4);
        assert_eq!(repo.query().filter_is_null("note").fetch_count().await.unwrap(), 5);
        assert_eq!(repo.query().filter_is_not_null("note").fetch_count().await.unwrap(), 15);
        assert_eq!(repo.query().filter_eq("active", "true").fetch_count().await.unwrap(), 10);
        assert_eq!(repo.query().filter_gt("price", "28").fetch_count().await.unwrap(), 2, "float comparison");
        let spec = Spec::Or(
            Box::new(Spec::Eq("qty", "1".into())),
            Box::new(Spec::And(Box::new(Spec::Gte("qty", "15".into())), Box::new(Spec::Not(Box::new(Spec::IsNull("note")))))),
        );
        assert_eq!(repo.query().filter_spec(spec).order_by_asc("qty").fetch_all().await.map(names).unwrap(), [1, 15, 17, 18, 19]);
        assert_eq!(repo.query().order_by_desc("qty").limit(3).fetch_all().await.map(names).unwrap(), [20, 19, 18]);
        assert_eq!(repo.query().order_by_asc("qty").offset(17).fetch_all().await.map(names).unwrap(), [18, 19, 20], "offset without limit");
        assert_eq!(repo.query().order_by_asc("qty").limit(2).offset(5).fetch_all().await.map(names).unwrap(), [6, 7]);
        let page = repo.query().filter_gt("qty", "10").order_by_asc("qty").fetch_page(1, 4).await.unwrap();
        assert_eq!(page.total, 10);
        assert_eq!(page.items.iter().map(|i| i.qty).collect::<Vec<_>>(), [15, 16, 17, 18]);
        assert_eq!(repo.query().filter_eq("qty", "3").fetch_one().await.unwrap().map(|i| i.qty), Some(3));
        assert_eq!(repo.query().filter_eq("qty", "999").fetch_one().await.unwrap(), None);
        assert!(repo.query().filter_eq("no_such_field", "1").fetch_all().await.is_err(), "unknown field is an error");
        // A filter value is a bound parameter, never SQL.
        assert_eq!(repo.query().filter_eq("name", "x' OR '1'='1").fetch_count().await.unwrap(), 0);
        // Aggregates over every matching row, whatever the window.
        let aggs = repo
            .query()
            .filter_gt("qty", "10")
            .order_by_asc("qty")
            .limit(2)
            .fetch_aggregates(vec![("qty", AggregateFn::Sum), ("qty", AggregateFn::Avg), ("qty", AggregateFn::Min), ("qty", AggregateFn::Max), ("note", AggregateFn::Count), ("price", AggregateFn::Sum)])
            .await
            .unwrap();
        assert_eq!(aggs, [Some(155.0), Some(15.5), Some(11.0), Some(20.0), Some(7.0), Some(232.5)]);
        let none = repo.query().filter_gt("qty", "999").fetch_aggregates(vec![("qty", AggregateFn::Sum), ("qty", AggregateFn::Count)]).await.unwrap();
        assert_eq!(none, [None, Some(0.0)], "no rows: SUM is NULL, COUNT is 0");
        assert!(repo.query().fetch_aggregates(vec![("no_such_field", AggregateFn::Sum)]).await.is_err());
        // Row estimates: a number where the planner gives one, a refusal elsewhere — never an error.
        let estimate = repo.query().filter_gt("qty", "10").fetch_count_estimate().await;
        match (h.dialect().explain_rows(), estimate) {
            (Some(_), Ok(_)) | (None, Err(OrmError::Unsupported(_))) => {}
            (_, other) => panic!("{}: row estimate {other:?}", h.dialect().name()),
        }
        // `contains` is literal text: the LIKE wildcards and the escape char are characters.
        for name in ["50% off", "a_b", "say! [now]"] {
            repo.save(Item { id: 0, name: name.into(), qty: 100, price: 0.0, active: false, note: None }).await.unwrap();
        }
        let containing = |v: &'static str| {
            let repo = &repo;
            async move { repo.query().filter_spec(Spec::contains("name", v)).fetch_count().await.unwrap() }
        };
        assert_eq!(containing("item-1").await, 10);
        assert_eq!(containing("%").await, 1, "a % in the value is a percent sign");
        assert_eq!(containing("_").await, 1, "an _ is an underscore");
        assert_eq!(containing("! [").await, 1, "the escape char and SQL Server's [");
        assert_eq!(containing("nowhere").await, 0);
    });
}

fn binary_and_long_text<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<File, H>(&h, &db).await;
        let repo = db.repository::<File>();
        let every_byte: Vec<u8> = (0..=255u8).cycle().take(1000).collect();
        let big: Vec<u8> = (0..1_000_000u32).map(|i| (i.wrapping_mul(2654435761) >> 24) as u8).collect();
        let long_text = "kernway ".repeat(375); // 3000 bytes: within every backend's String limit
        for f in [
            File { id: 0, body: long_text.clone(), data: every_byte.clone(), thumb: None },
            File { id: 0, body: "Việt ✓".into(), data: big.clone(), thumb: Some(vec![0, 255, 1]) },
            File { id: 0, body: String::new(), data: vec![], thumb: Some(vec![9]) },
        ] {
            let saved = repo.save(f.clone()).await.unwrap_or_else(|e| panic!("save {} bytes: {e}", f.data.len()));
            let got = repo.find_by_id(&saved.id).await.unwrap().unwrap();
            assert_eq!(got.body, f.body);
            assert!(got.data == f.data, "{} bytes intact", f.data.len());
            assert_eq!(got.thumb, f.thumb);
        }
        assert_eq!(repo.find_all().await.unwrap().len(), 3);
    });
}

/// A raw query (the path tools like a database studio take) keeps binary
/// columns as exact bytes — never a lossy UTF-8 copy — reports which
/// columns are binary, renders bytes as `0x…` text, and takes the bytes it
/// read back as a parameter.
fn raw_binary_values<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<File, H>(&h, &db).await;
        let d = h.dialect();
        let photo = vec![0x00, 0xFF, 0x10, 0x80, 0x7F];
        let code = vec![0xDE, 0xAD, 0xBE, 0xEF];
        let saved = db.repository::<File>().save(File { id: 0, body: "text ✓".into(), data: photo.clone(), thumb: Some(code.clone()) }).await.unwrap();
        let (t, id_, body, data, thumb) = (d.quote_identifier("conf_files"), d.quote_identifier("id"), d.quote_identifier("body"), d.quote_identifier("data"), d.quote_identifier("thumb"));
        let select = format!("SELECT {id_}, {body}, {data}, {thumb} FROM {t}");
        let mut rows: Vec<Vec<Value>> = Vec::new();
        let out = db
            .query_each(&select, &[], |r| {
                rows.push(r);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][2], Value::Bytes(photo.clone()), "a binary column is its exact bytes");
        assert_eq!(rows[0][3], Value::Bytes(code.clone()));
        assert!(rows[0][2].is_binary() && !rows[0][1].is_binary());
        assert_eq!(rows[0][1].as_str(), Some("text ✓"));
        assert_eq!(rows[0][2].to_text().as_deref(), Some("0x00FF10807F"), "binary as text: exact hex, never lossy");
        // The column types say which columns are bytes.
        assert_eq!(out.column_info.len(), 4, "{:?}", out.column_info);
        let binary: Vec<bool> = out.column_info.iter().map(|c| c.binary).collect();
        assert_eq!(binary, [false, false, true, true], "{:?}", out.column_info);
        assert!(out.column_info.iter().all(|c| !c.type_name.is_empty()), "{:?}", out.column_info);
        // The bytes read go back unchanged as a parameter.
        let read = rows[0][2].as_bytes().unwrap().to_vec();
        let update = format!("UPDATE {t} SET {thumb} = {} WHERE {id_} = {}", d.placeholder(1), d.placeholder(2));
        db.execute_with(&update, &[Param::Bytes(read), Param::Int(saved.id)]).await.unwrap();
        let got = db.repository::<File>().find_by_id(&saved.id).await.unwrap().unwrap();
        assert_eq!(got.thumb, Some(photo), "bytes read, written back, read again: unchanged");
    });
}

fn unique_violation<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Member, H>(&h, &db).await;
        let repo = db.repository::<Member>();
        repo.save(Member { code: "A1".into(), email: "a@x.io".into(), level: 1 }).await.unwrap();
        let e = repo.save(Member { code: "B2".into(), email: "a@x.io".into(), level: 2 }).await.unwrap_err();
        assert!(matches!(e, OrmError::UniqueViolation { .. }), "duplicate unique value: {e}");
        // A manual key that exists is updated, not inserted.
        repo.save(Member { code: "A1".into(), email: "a@x.io".into(), level: 9 }).await.unwrap();
        assert_eq!(repo.find_by_id(&"A1".to_string()).await.unwrap().unwrap().level, 9);
        assert_eq!(repo.count().await.unwrap(), 1);
    });
}

fn transactions<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Wallet, H>(&h, &db).await;
        let repo = db.repository::<Wallet>();
        let w = repo.save(Wallet { id: 0, balance: 100 }).await.unwrap();
        let id = w.id;
        db.transaction(move |tx| {
            Box::pin(async move {
                let r = tx.repository::<Wallet>();
                let mut w = r.find_by_id_for_update(&id).await?.ok_or(OrmError::NotFound)?;
                w.balance -= 30;
                r.save(w).await?;
                r.save(Wallet { id: 0, balance: 1 }).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(repo.find_by_id(&id).await.unwrap().unwrap().balance, 70, "committed");
        assert_eq!(repo.count().await.unwrap(), 2, "insert inside the transaction committed");
        let r: Result<(), OrmError> = db
            .transaction(move |tx| {
                Box::pin(async move {
                    let r = tx.repository::<Wallet>();
                    let mut w = r.find_by_id(&id).await?.ok_or(OrmError::NotFound)?;
                    w.balance = 0;
                    r.save(w).await?;
                    r.delete_by_id(&id).await?;
                    Err(OrmError::Query("abort".into()))
                })
            })
            .await;
        assert!(r.is_err());
        assert_eq!(repo.find_by_id(&id).await.unwrap().unwrap().balance, 70, "rolled back");
        // Outside a transaction every write is committed on its own: a fresh
        // connection sees it.
        repo.save(Wallet { id, balance: 71 }).await.unwrap();
        let other = h.connect().await;
        assert_eq!(other.repository::<Wallet>().find_by_id(&id).await.unwrap().unwrap().balance, 71);
    });
}

fn row_lock_no_lost_update<H: Harness>(h: H) {
    let id = {
        let h = h.clone();
        let mut id = 0;
        block(async {
            let db = h.connect().await;
            fresh_table::<Wallet, H>(&h, &db).await;
            id = db.repository::<Wallet>().save(Wallet { id: 0, balance: 100 }).await.unwrap().id;
        });
        id
    };
    let credit = |hold_ms: u64| {
        let h = h.clone();
        std::thread::spawn(move || {
            block(async move {
                let db = h.connect().await;
                db.transaction(move |tx| {
                    Box::pin(async move {
                        let r = tx.repository::<Wallet>();
                        let mut w = r.find_by_id_for_update(&id).await?.ok_or(OrmError::NotFound)?;
                        rt_core::sleep(std::time::Duration::from_millis(hold_ms)).await;
                        w.balance += 10;
                        r.save(w).await?;
                        Ok(())
                    })
                })
                .await
                .unwrap();
            })
        })
    };
    let a = credit(400);
    std::thread::sleep(std::time::Duration::from_millis(100));
    let b = credit(0);
    a.join().unwrap();
    b.join().unwrap();
    block(async move {
        let db = h.connect().await;
        assert_eq!(db.repository::<Wallet>().find_by_id(&id).await.unwrap().unwrap().balance, 120, "no lost update");
    });
}


fn raw_sql<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        for i in 1..=6i64 {
            repo.save(item(&format!("r{i}"), i, i as f64 / 4.0, i % 2 == 0, None)).await.unwrap();
        }
        let d = h.dialect();
        let q = |s: &str| d.quote_identifier(s);
        let (t, name, qty, price, active) = (q("conf_items"), q("name"), q("qty"), q("price"), q("active"));
        // Placeholders are numbered from 1 ($1, :1), as the engine numbers them.
        let p = |i: usize| d.placeholder(i + 1);

        // Any query, bound parameters, typed values.
        let rows = db
            .query(&format!("SELECT {name}, {qty}, {price} FROM {t} WHERE {qty} > {} ORDER BY {qty} DESC", p(0)), params![4])
            .await
            .unwrap();
        assert_eq!(rows.rows.len(), 2);
        assert_eq!(rows.get(0, "name").and_then(Value::as_str), Some("r6"));
        assert_eq!(rows.get(0, "qty").and_then(Value::as_i64), Some(6));
        assert_eq!(rows.get(1, "price").and_then(Value::as_f64), Some(1.25));

        // Aggregates grouped, mapped onto an entity by column name.
        let mut totals: Vec<ItemTotal> = db
            .query_as(
                &format!("SELECT {active} AS {}, COUNT(*) AS {}, SUM({qty}) AS {} FROM {t} GROUP BY {active}", q("active"), q("n"), q("total")),
                &[],
            )
            .await
            .unwrap();
        totals.sort_by_key(|t| t.active);
        assert_eq!(
            totals,
            vec![ItemTotal { active: false, n: 3, total: 9 }, ItemTotal { active: true, n: 3, total: 12 }]
        );
        assert_eq!(
            db.query_scalar(&format!("SELECT COUNT(*) FROM {t} WHERE {name} LIKE {}", p(0)), params!["r%"]).await.unwrap().as_i64(),
            Some(6)
        );

        // Statements report rows affected; streaming visits every row.
        let n = db.execute_with(&format!("UPDATE {t} SET {qty} = {qty} * 10 WHERE {qty} <= {}", p(0)), params![3]).await.unwrap();
        assert_eq!(n, 3);
        let mut sum = 0;
        db.query_each(&format!("SELECT {qty} FROM {t}"), &[], |r| {
            sum += r[0].as_i64().unwrap();
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(sum, 10 + 20 + 30 + 4 + 5 + 6);

        // NULL and text parameters.
        let none: Option<String> = None;
        let n = db
            .execute_with(&format!("UPDATE {t} SET {} = {} WHERE {name} = {}", q("note"), p(0), p(1)), &[Param::from(none), "r1".into()])
            .await
            .unwrap();
        assert_eq!(n, 1);

        // Many rows of one statement (array DML where the backend has it).
        let rows: Vec<Vec<Param>> = (0..30i64).map(|i| vec![(100 + i).into(), format!("m{i}").into()]).collect();
        let n = db
            .execute_many(&format!("UPDATE {t} SET {qty} = {} WHERE {name} = {}", p(0), p(1)), &rows)
            .await
            .unwrap();
        assert_eq!(n, 0, "no row named m*");
        let rows: Vec<Vec<Param>> = (1..=6i64).map(|i| vec![(1000 + i).into(), format!("r{i}").into()]).collect();
        let n = db.execute_many(&format!("UPDATE {t} SET {qty} = {} WHERE {name} = {}", p(0), p(1)), &rows).await.unwrap();
        assert_eq!(n, 6);
        assert_eq!(
            db.query_scalar(&format!("SELECT SUM({qty}) FROM {t}"), &[]).await.unwrap().as_i64(),
            Some(6 * 1000 + 21)
        );

        // Hand-written SQL inside a transaction rolls back with it.
        let r: Result<(), OrmError> = db
            .transaction(move |tx| {
                let (t, qty) = (t.clone(), qty.clone());
                Box::pin(async move {
                    tx.execute_with(&format!("DELETE FROM {t} WHERE {qty} > {}", p(0)), params![0]).await?;
                    let left = tx.query(&format!("SELECT COUNT(*) FROM {t}"), &[]).await?;
                    assert_eq!(left.rows[0][0].as_i64(), Some(0));
                    Err(OrmError::Query("abort".into()))
                })
            })
            .await;
        assert!(r.is_err());
        assert_eq!(repo.count().await.unwrap(), 6, "raw DELETE rolled back");
    });
}

fn select_joins_and_aggregates<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        fresh_table::<Tag, H>(&h, &db).await;
        let items = db.repository::<Item>();
        let tags = db.repository::<Tag>();
        let mut ids = Vec::new();
        for i in 1..=6i64 {
            ids.push(items.save(item(&format!("s{i}"), i, i as f64 * 0.5, i % 2 == 0, None)).await.unwrap().id);
        }
        // s1: a, b · s2: a · s3: none · s4: b, c, d · s5: a · s6: none
        for (item_ix, label) in [(0, "a"), (0, "b"), (1, "a"), (3, "b"), (3, "c"), (3, "d"), (4, "a")] {
            tags.save(Tag { id: 0, item_id: ids[item_ix], label: label.into() }).await.unwrap();
        }

        // GROUP BY with aggregates, read into a plain struct.
        #[derive(Debug, Deserialize, PartialEq)]
        struct ByActive {
            active: bool,
            n: i64,
            total: i64,
            avg_price: f64,
            max_name: String,
        }
        let got: Vec<ByActive> = db
            .select::<Item>()
            .group_by(col::<Item>("active"))
            .aggregate("n", Agg::Count)
            .aggregate("total", Agg::Sum(col::<Item>("qty")))
            .aggregate("avg_price", Agg::Avg(col::<Item>("price")))
            .aggregate("max_name", Agg::Max(col::<Item>("name")))
            .order_by("active", true)
            .fetch_as()
            .await
            .unwrap();
        assert_eq!(
            got,
            [
                ByActive { active: false, n: 3, total: 9, avg_price: 1.5, max_name: "s5".into() },
                ByActive { active: true, n: 3, total: 12, avg_price: 2.0, max_name: "s6".into() },
            ]
        );

        // JOIN + WHERE on both sides + GROUP BY + HAVING + ORDER BY + LIMIT.
        #[derive(Debug, Deserialize, PartialEq)]
        struct TagCount {
            name: String,
            tags: i64,
            labels: i64,
        }
        let q = db
            .select::<Item>()
            .join::<Tag>(col::<Item>("id"), "item_id")
            .filter(Spec::gt("qty", "0"))
            .filter_on::<Tag>(Spec::ne("label", "zzz"))
            .group_by(col::<Item>("name"))
            .aggregate("tags", Agg::CountOf(col::<Tag>("id")))
            .aggregate("labels", Agg::CountDistinct(col::<Tag>("label")))
            .having("tags", Cmp::Gte, 2)
            .order_by("tags", false);
        assert_eq!(q.to_sql().1.len(), 3, "values are bound, never inlined");
        let busiest: Vec<TagCount> = q.fetch_as().await.unwrap();
        assert_eq!(
            busiest,
            [TagCount { name: "s4".into(), tags: 3, labels: 3 }, TagCount { name: "s1".into(), tags: 2, labels: 2 }]
        );
        let first: Vec<TagCount> = db
            .select::<Item>()
            .join::<Tag>(col::<Item>("id"), "item_id")
            .group_by(col::<Item>("name"))
            .aggregate("tags", Agg::Count)
            .aggregate("labels", Agg::CountDistinct(col::<Tag>("label")))
            .order_by("tags", false)
            .order_by("name", true)
            .limit(1)
            .fetch_as()
            .await
            .unwrap();
        assert_eq!(first, [TagCount { name: "s4".into(), tags: 3, labels: 3 }]);

        // Counting groups, and rows of a join.
        let groups = db
            .select::<Item>()
            .join::<Tag>(col::<Item>("id"), "item_id")
            .group_by(col::<Item>("id"))
            .aggregate("n", Agg::Count)
            .fetch_count()
            .await
            .unwrap();
        assert_eq!(groups, 4, "items with at least one tag");
        let tagged_a = db
            .select::<Item>()
            .join::<Tag>(col::<Item>("id"), "item_id")
            .filter_on::<Tag>(Spec::eq("label", "a"))
            .fetch_count()
            .await
            .unwrap();
        assert_eq!(tagged_a, 3);

        // Entities through a join: the root rows, and pairs with a LEFT JOIN.
        let mut with_b = db
            .select::<Item>()
            .join::<Tag>(col::<Item>("id"), "item_id")
            .filter_on::<Tag>(Spec::eq("label", "b"))
            .fetch_all()
            .await
            .unwrap();
        with_b.sort_by_key(|i| i.qty);
        assert_eq!(with_b.iter().map(|i| i.name.as_str()).collect::<Vec<_>>(), ["s1", "s4"]);
        let pairs = db
            .select::<Item>()
            .left_join::<Tag>(col::<Item>("id"), "item_id")
            .filter(Spec::lte("qty", "3"))
            .order_by_col(col::<Item>("qty"), true)
            .order_by_col(col::<Tag>("label"), true)
            .fetch_joined::<Tag>()
            .await
            .unwrap();
        let shape: Vec<(String, Option<String>)> =
            pairs.iter().map(|(i, t)| (i.name.clone(), t.as_ref().map(|t| t.label.clone()))).collect();
        assert_eq!(
            shape,
            [
                ("s1".to_string(), Some("a".to_string())),
                ("s1".to_string(), Some("b".to_string())),
                ("s2".to_string(), Some("a".to_string())),
                ("s3".to_string(), None),
            ]
        );
        assert!(pairs.iter().all(|(i, t)| t.as_ref().is_none_or(|t| t.item_id == i.id)));

        // Aggregates over the whole selection, and an empty one.
        #[derive(Debug, Deserialize, PartialEq)]
        struct Whole {
            n: i64,
            total: Option<i64>,
        }
        let whole: Vec<Whole> = db
            .select::<Item>()
            .aggregate("n", Agg::Count)
            .aggregate("total", Agg::Sum(col::<Item>("qty")))
            .fetch_as()
            .await
            .unwrap();
        assert_eq!(whole, [Whole { n: 6, total: Some(21) }]);
        let none: Vec<Whole> = db
            .select::<Item>()
            .filter(Spec::gt("qty", "100"))
            .aggregate("n", Agg::Count)
            .aggregate("total", Agg::Sum(col::<Item>("qty")))
            .fetch_as()
            .await
            .unwrap();
        assert_eq!(none, [Whole { n: 0, total: None }]);

        // Mistakes are errors, not wrong SQL.
        assert!(db.select::<Item>().filter_on::<Tag>(Spec::eq("label", "a")).fetch_count().await.is_err(), "not joined");
        assert!(db.select::<Item>().group_by(col::<Item>("nope")).aggregate("n", Agg::Count).fetch_rows().await.is_err());
        assert!(db.select::<Item>().aggregate("n", Agg::Count).having("m", Cmp::Gt, 1).fetch_rows().await.is_err());
    });
}

/// `execute_many` behaves as if the rows ran one by one: on a failure at row
/// k, rows before it stay applied and rows after it are not run.
fn execute_many_failure_semantics<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Member, H>(&h, &db).await;
        let d = h.dialect();
        let q = |s: &str| d.quote_identifier(s);
        let insert = format!(
            "INSERT INTO {} ({}, {}, {}) VALUES ({}, {}, {})",
            q("conf_members"),
            q("code"),
            q("email"),
            q("level"),
            d.placeholder(1),
            d.placeholder(2),
            d.placeholder(3)
        );
        let row = |c: &str, e: &str, l: i64| -> Vec<Param> { vec![c.into(), e.into(), l.into()] };
        let count = |db: &H::Driver| {
            let sql = format!("SELECT COUNT(*) FROM {}", q("conf_members"));
            let db = db.deref().clone();
            async move { db.query_scalar(&sql, &[]).await.unwrap().as_i64().unwrap() }
        };

        // Many rows in one call (more than one pipelined flight on MySQL).
        let many: Vec<Vec<Param>> = (0..1200).map(|i| row(&format!("m{i}"), &format!("m{i}@x"), i)).collect();
        assert_eq!(db.execute_many(&insert, &many).await.unwrap(), 1200);
        assert_eq!(count(&db).await, 1200);
        fresh_table::<Member, H>(&h, &db).await;

        // Outside a transaction: row 3 repeats row 1's e-mail.
        let rows = vec![row("a", "a@x", 1), row("b", "b@x", 2), row("c", "a@x", 3), row("d", "d@x", 4)];
        let err = db.execute_many(&insert, &rows).await.unwrap_err();
        assert!(matches!(err, OrmError::UniqueViolation { .. }), "{err:?}");
        assert_eq!(count(&db).await, 2, "rows before the failure applied, none after");
        let codes = db.query(&format!("SELECT {} FROM {} ORDER BY {}", q("code"), q("conf_members"), q("code")), &[]).await.unwrap();
        assert_eq!(codes.rows.iter().map(|r| r[0].as_str().unwrap().to_string()).collect::<Vec<_>>(), ["a", "b"]);

        // Inside a transaction: the same, and the transaction goes on.
        let insert2 = insert.clone();
        let r: Result<i64, OrmError> = db
            .transaction(move |tx| {
                let insert = insert2.clone();
                Box::pin(async move {
                    let rows = vec![row("e", "e@x", 5), row("f", "a@x", 6), row("g", "g@x", 7)];
                    assert!(tx.execute_many(&insert, &rows).await.is_err());
                    tx.execute_many(&insert, &[row("h", "h@x", 8), row("i", "i@x", 9)]).await?;
                    let n = tx.query(&format!("SELECT COUNT(*) FROM {}", d.quote_identifier("conf_members")), &[]).await?;
                    Ok(n.rows[0][0].as_i64().unwrap())
                })
            })
            .await;
        assert_eq!(r.unwrap(), 5, "a, b + e (before the failure) + h, i");
        assert_eq!(count(&db).await, 5, "committed");
    });
}

/// Server-side cursors: batches fetched on demand, other statements on the
/// same transaction in between. Every backend must support them.
fn server_cursors<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        for i in 1..=25i64 {
            repo.save(item(&format!("c{i:02}"), i, 0.0, false, None)).await.unwrap();
        }
        let d = h.dialect();
        let q = |s: &str| d.quote_identifier(s);
        let select = format!("SELECT {}, {} FROM {} WHERE {} > {} ORDER BY {}", q("id"), q("qty"), q("conf_items"), q("qty"), d.placeholder(1), q("qty"));
        let mut cur = db.cursor(&select, params![0]).await.unwrap();
        assert_eq!(cur.columns().iter().map(|c| c.to_ascii_lowercase()).collect::<Vec<_>>(), ["id", "qty"]);
        let mut seen = Vec::new();
        let mut batches = 0;
        while let Some(b) = cur.next_batch(10).await.unwrap() {
            assert!(b.rows.len() <= 10);
            batches += 1;
            seen.extend(b.rows.iter().map(|r| r[1].as_i64().unwrap()));
        }
        assert_eq!(seen, (1..=25).collect::<Vec<_>>());
        assert!(batches >= 3);
        assert!(cur.next_batch(10).await.unwrap().is_none(), "stays exhausted");

        // Closing early returns the connection cleanly; it keeps working.
        let mut early = db.cursor(&select, params![0]).await.unwrap();
        assert_eq!(early.next_batch(5).await.unwrap().unwrap().rows.len(), 5);
        early.close().await.unwrap();
        assert_eq!(repo.count().await.unwrap(), 25);

        // In a transaction: update each row while walking the cursor.
        let (select2, upd) = (
            select.clone(),
            format!("UPDATE {} SET {} = {} WHERE {} = {}", q("conf_items"), q("price"), d.placeholder(1), q("id"), d.placeholder(2)),
        );
        db.transaction(move |tx| {
            let (select, upd) = (select2.clone(), upd.clone());
            Box::pin(async move {
                let mut cur = tx.open_cursor(&select, params![0]).await?;
                while let Some(b) = tx.fetch(&mut cur, 7).await? {
                    for r in &b.rows {
                        let id = r[0].as_i64().unwrap();
                        tx.execute_with(&upd, params![r[1].as_i64().unwrap() as f64 * 2.0, id]).await?;
                    }
                }
                Ok(())
            })
        })
        .await
        .unwrap();
        let sum = db.query_scalar(&format!("SELECT SUM({}) FROM {}", q("price"), q("conf_items")), &[]).await.unwrap();
        assert_eq!(sum.as_f64(), Some(2.0 * 325.0));

        // A cursor over a statement without rows is refused.
        let bad = db.cursor(&format!("UPDATE {} SET {} = 0", q("conf_items"), q("qty")), &[]).await;
        assert!(bad.is_err());
    });
}

/// A transaction whose future is dropped half-way (a timeout around it) must
/// not hand its connection — still inside the transaction — to the next
/// caller: its work is not committed, and every later transaction starts
/// clean.
fn cancelled_transactions_leave_the_pool_clean<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        for round in 0..3 {
            let abandoned = rt_core::timeout(
                std::time::Duration::from_millis(100),
                db.transaction(move |tx| {
                    Box::pin(async move {
                        tx.repository::<Item>().save(item(&format!("abandoned {round}"), 1, 0.0, false, None)).await?;
                        rt_core::sleep(std::time::Duration::from_secs(30)).await;
                        Ok(())
                    })
                }),
            )
            .await;
            // A leftover open transaction would make this begin fail at once
            // instead of timing out.
            assert!(abandoned.is_err(), "round {round}: expected a timeout, got {abandoned:?}");
        }
        // Many transactions afterwards, each on whatever connection the pool
        // hands out: none finds itself inside a leftover transaction.
        for i in 0..12i64 {
            db.transaction(move |tx| {
                Box::pin(async move {
                    tx.repository::<Item>().save(item(&format!("after {i}"), i, 0.0, true, None)).await?;
                    Ok(())
                })
            })
            .await
            .unwrap_or_else(|e| panic!("transaction {i} after the abandoned ones: {e}"));
        }
        let all = repo.find_all().await.unwrap();
        assert_eq!(all.len(), 12, "nothing of the abandoned transactions was committed");
        assert!(all.iter().all(|i| i.name.starts_with("after")));
    });
}

/// `Option<number>` and `i32` columns: NULL and values at the edges round
/// trip, can be filtered on, and change between NULL and a value.
fn optional_and_narrow_columns<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Optionals, H>(&h, &db).await;
        let repo = db.repository::<Optionals>();
        let none = Optionals { id: 0, small: 0, maybe_i64: None, maybe_i32: None, maybe_f64: None, maybe_bool: None, maybe_text: None };
        let cases = [
            none.clone(),
            Optionals {
                small: i32::MAX,
                maybe_i64: Some(i64::MAX),
                maybe_i32: Some(i32::MIN),
                maybe_f64: Some(-1.5),
                maybe_bool: Some(false),
                maybe_text: Some("x".into()),
                ..none.clone()
            },
            Optionals { small: i32::MIN, maybe_i64: Some(0), maybe_i32: Some(0), maybe_f64: Some(0.0), maybe_bool: Some(true), ..none.clone() },
            Optionals { small: -7, maybe_i64: Some(i64::MIN), maybe_i32: Some(i32::MAX), ..none.clone() },
        ];
        let mut ids = Vec::new();
        for c in cases {
            let saved = repo.save(c.clone()).await.unwrap_or_else(|e| panic!("save {c:?}: {e}"));
            let got = repo.find_by_id(&saved.id).await.unwrap().unwrap();
            assert_eq!(got, Optionals { id: saved.id, ..c }, "round trip");
            ids.push(saved.id);
        }
        let n = |f: Box<dyn kernway_orm_core::query::QueryBuilder<Optionals>>| async move { f.fetch_count().await.unwrap() };
        assert_eq!(n(repo.query().filter_is_null("maybe_i64")).await, 1);
        assert_eq!(n(repo.query().filter_is_null("maybe_bool")).await, 2);
        assert_eq!(n(repo.query().filter_eq("maybe_bool", "false")).await, 1);
        assert_eq!(n(repo.query().filter_gt("maybe_i32", "-1")).await, 2);
        assert_eq!(n(repo.query().filter_lt("small", "0")).await, 2);
        // A value becomes NULL and back.
        let mut row = repo.find_by_id(&ids[1]).await.unwrap().unwrap();
        row.maybe_i64 = None;
        row.maybe_bool = None;
        repo.save(row.clone()).await.unwrap();
        assert_eq!(repo.find_by_id(&ids[1]).await.unwrap().unwrap(), row);
        row.maybe_i64 = Some(42);
        repo.save(row.clone()).await.unwrap();
        assert_eq!(repo.find_by_id(&ids[1]).await.unwrap().unwrap(), row);
        // Mapped from hand-written SQL too.
        let d = h.dialect();
        let all: Vec<Optionals> = db.query_as(&format!("SELECT * FROM {}", d.quote_identifier("conf_optionals")), &[]).await.unwrap();
        assert_eq!(all.len(), 4);
        assert!(all.iter().any(|o| o.maybe_i64.is_none() && o.maybe_f64.is_none()));
    });
}

/// Batch calls with more values than one statement can bind on some
/// backends (SQL Server: 2,100 parameters; Oracle: 1,000 expressions in an
/// `IN` list) are split, not refused.
fn many_parameters<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        const N: usize = 2500;
        let rows: Vec<Item> = (0..N).map(|i| item(&format!("p{i:04}"), i as i64, 0.5, i % 3 == 0, None)).collect();
        let saved = repo.save_all(rows).await.unwrap_or_else(|e| panic!("save_all {N} rows: {e}"));
        assert_eq!(saved.len(), N);
        assert!(saved.iter().enumerate().all(|(i, s)| s.qty == i as i64), "in input order");
        let ids: Vec<i64> = saved.iter().map(|s| s.id).collect();
        let found = repo.find_all_by_ids(&ids).await.unwrap_or_else(|e| panic!("find_all_by_ids {N}: {e}"));
        assert_eq!(found.len(), N);
        let values: Vec<String> = ids.iter().map(|i| i.to_string()).collect();
        assert_eq!(repo.query().filter_in("id", values).fetch_count().await.unwrap_or_else(|e| panic!("filter_in {N}: {e}")), N as u64);
        // A text list longer than Oracle's 1,000 (bound, split with OR).
        let names: Vec<String> = (0..1500).map(|i| format!("p{i:04}")).collect();
        assert_eq!(repo.query().filter_in("name", names).fetch_count().await.unwrap_or_else(|e| panic!("filter_in 1500 names: {e}")), 1500);
        let page = repo.query().filter_in("id", ids.iter().map(|i| i.to_string()).collect()).order_by_desc("qty").fetch_page(0, 3).await.unwrap();
        assert_eq!((page.total, page.items.iter().map(|i| i.qty).collect::<Vec<_>>()), (N as u64, vec![2499, 2498, 2497]));
        repo.delete_all_by_ids(&ids[..2000]).await.unwrap_or_else(|e| panic!("delete_all_by_ids 2000: {e}"));
        assert_eq!(repo.count().await.unwrap(), (N - 2000) as u64);
        assert_eq!(repo.find_all().await.unwrap().iter().map(|i| i.qty).min(), Some(2000));
    });
}

/// A statement that fails — before any row, or after rows were already sent
/// — leaves its connection in sync: later statements get their own answers.
fn failed_statements_leave_connections_usable<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        for i in 1..=6i64 {
            repo.save(item(&format!("e{i}"), i, 0.0, false, None)).await.unwrap();
        }
        let d = h.dialect();
        let q = |s: &str| d.quote_identifier(s);
        let (t, name, qty) = (q("conf_items"), q("name"), q("qty"));
        let check = |round: usize| {
            let db = db.deref().clone();
            let (t, name, qty) = (t.clone(), name.clone(), qty.clone());
            async move {
                for i in 1..=6i64 {
                    let got = db
                        .query_scalar(&format!("SELECT {name} FROM {t} WHERE {qty} = {}", d.placeholder(1)), params![i])
                        .await
                        .unwrap_or_else(|e| panic!("round {round}: query {i}: {e}"));
                    assert_eq!(got.as_str(), Some(format!("e{i}").as_str()), "round {round}: answer {i} out of step");
                }
            }
        };
        for round in 0..3 {
            // Refused before execution.
            assert!(db.query("SELECT * FROM kw_no_such_table", &[]).await.is_err());
            assert!(db.execute("THIS IS NOT SQL").await.is_err());
            // Fails while rows stream: the third row divides by zero where the
            // backend raises it (some return NULL instead — also fine).
            let _ = db.query(&format!("SELECT {qty}, 10 / ({qty} - 3) FROM {t} ORDER BY {qty}"), &[]).await;
            let _ = db.cursor(&format!("SELECT {qty}, 10 / ({qty} - 3) FROM {t} ORDER BY {qty}"), &[]).await;
            check(round).await;
        }
        assert_eq!(repo.query().filter_like("name", "e%").fetch_count().await.unwrap(), 6);
    });
}

/// Many tasks on one executor share one pool: every task gets its own
/// answers, none waits forever.
fn one_pool_many_concurrent_tasks<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        const TASKS: i64 = 24;
        const ROUNDS: i64 = 5;
        let done = std::rc::Rc::new(std::cell::Cell::new(0));
        for t in 0..TASKS {
            let (db, done) = (db.deref().clone(), done.clone());
            rt_core::spawn(async move {
                let repo = db.repository::<Item>();
                for r in 0..ROUNDS {
                    let name = format!("t{t}-r{r}");
                    let saved = repo.save(item(&name, t * 100 + r, 0.0, t % 2 == 0, Some(&name))).await.unwrap();
                    let got = repo.find_by_id(&saved.id).await.unwrap().unwrap();
                    assert_eq!(got.name, name, "task {t} got another task's row");
                    let mine = repo.query().filter_like("name", &format!("t{t}-%")).fetch_count().await.unwrap();
                    assert_eq!(mine, (r + 1) as u64, "task {t} round {r}");
                    if r % 2 == 1 {
                        rt_core::sleep(std::time::Duration::from_millis(1)).await;
                    }
                }
                done.set(done.get() + 1);
            });
        }
        let by = std::time::Instant::now() + std::time::Duration::from_secs(120);
        while done.get() < TASKS && std::time::Instant::now() < by {
            rt_core::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(done.get(), TASKS, "every task finished");
        assert_eq!(db.repository::<Item>().count().await.unwrap(), (TASKS * ROUNDS) as u64);
    });
}

/// Every kind of call — repository, query builder, hand-written SQL,
/// transactions, cursors, failed statements — hands its connection back to
/// the pool: run one after another, they never open a second connection.
fn connections_are_reused<H: Harness>(h: H) {
    block(async move {
        let db = h.connect().await;
        fresh_table::<Item, H>(&h, &db).await;
        let repo = db.repository::<Item>();
        let d = h.dialect();
        let t = d.quote_identifier("conf_items");
        let before = db.pool().connections_opened();
        for i in 0..5i64 {
            let saved = repo.save(item(&format!("u{i}"), i, 0.0, true, None)).await.unwrap();
            repo.find_by_id(&saved.id).await.unwrap().unwrap();
            repo.save_all(vec![item("a", 1, 0.0, false, None), item("b", 2, 0.0, false, None)]).await.unwrap();
            repo.find_all_by_ids(&[saved.id]).await.unwrap();
            repo.count().await.unwrap();
            repo.exists_by_id(&saved.id).await.unwrap();
            repo.find_all().await.unwrap();
            repo.query().filter_gt("qty", "0").fetch_all().await.unwrap();
            repo.query().filter_gt("qty", "0").fetch_count().await.unwrap();
            repo.query().order_by_asc("qty").fetch_page(0, 2).await.unwrap();
            db.query(&format!("SELECT COUNT(*) FROM {t}"), &[]).await.unwrap();
            db.query_scalar(&format!("SELECT COUNT(*) FROM {t}"), &[]).await.unwrap();
            db.execute_with(&format!("UPDATE {t} SET {} = {}", d.quote_identifier("price"), d.placeholder(1)), params![1.5]).await.unwrap();
            let mut cur = db.cursor(&format!("SELECT {} FROM {t}", d.quote_identifier("qty")), &[]).await.unwrap();
            while cur.next_batch(3).await.unwrap().is_some() {}
            db.transaction(move |tx| {
                Box::pin(async move {
                    tx.repository::<Item>().save(item("tx", 9, 0.0, false, None)).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
            let _: Result<(), OrmError> = db.transaction(|_tx| Box::pin(async { Err(OrmError::Query("rolled back".into())) })).await;
            assert!(db.query("SELECT * FROM kw_no_such_table", &[]).await.is_err());
            repo.delete_by_id(&saved.id).await.unwrap();
        }
        let opened = db.pool().connections_opened() - before;
        assert_eq!(opened, 0, "{opened} connections opened for calls made one after another: some call discards its connection");
    });
}
