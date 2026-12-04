//! kernway-orm-web's edit lease on a real SQL table: the insert race, the
//! typed filter on `expires_at`, renew, take-over and release.

use std::time::Duration;

use kernway_orm_core::{Driver, Entity, SqlDialect};
use kernway_orm_sqlite::{SqliteDialect, SqliteDriver};
use kernway_orm_web::lease::{self, EditLease, Lease};

fn run<F: std::future::Future>(f: F) -> F::Output {
    rt_core::Executor::new().unwrap().block_on(f).unwrap()
}

#[test]
fn a_lease_is_held_renewed_taken_over_and_released() {
    run(async {
        let db = SqliteDriver::open_in_memory().await.unwrap();
        db.execute_script(&SqliteDialect.create_table_sql(EditLease::table_name(), EditLease::columns())).await.unwrap();
        let repo = db.repository::<EditLease>();
        let (r, min) = ("order:42", Duration::from_secs(60));

        let Lease::Granted { expires_at } = lease::acquire(&*repo, r, "an", min).await.unwrap() else { panic!("free") };
        assert_eq!(lease::acquire(&*repo, r, "binh", min).await.unwrap(), Lease::HeldBy { holder: "an".into(), expires_at });
        assert!(matches!(lease::acquire(&*repo, r, "an", min).await.unwrap(), Lease::Granted { .. }), "renewed");
        assert_eq!(lease::holder(&*repo, r).await.unwrap().unwrap().holder, "an");

        assert!(lease::release(&*repo, r, "an").await.unwrap());
        assert_eq!(lease::holder(&*repo, r).await.unwrap(), None);
        // A lease that has already lapsed is taken over by the next editor.
        assert!(matches!(lease::acquire(&*repo, r, "binh", Duration::ZERO).await.unwrap(), Lease::Granted { .. }));
        std::thread::sleep(Duration::from_millis(3));
        assert!(matches!(lease::acquire(&*repo, r, "chi", min).await.unwrap(), Lease::Granted { .. }));
        assert!(!lease::release(&*repo, r, "binh").await.unwrap(), "binh's lease was taken over");
        assert_eq!(repo.count().await.unwrap(), 1, "one row per resource");
    });
}
