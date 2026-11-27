//! Live TLS integration tests for `spyd_rust_driver::orm`.
//!
//! Skips cleanly when `SPYDDB_ADDRESS` is unset so `cargo test` passes offline.

use spyd_core::types::datum::Value;
use spyd_rust_driver::orm::{
    Database, Decimal, IntoSpydValue, MIGRATIONS_COLLECTION, Migration, Model, PreparedQuery,
    SCHEMA_COLLECTION, SyncOptions, Transaction, count, quote_identifier, sum,
};
use spyd_rust_driver::{Client, Error, spyd_model};

spyd_model! {
    #[collection = "rust_orm_users"]
    #[index(name = "idx_rust_orm_users_name_active", fields = ["name", "active"])]
    pub struct RustOrmUser {
        #[primary]
        #[auto_increment]
        pub id: Option<u64>,
        #[not_null]
        #[unique]
        #[spyd_type = String(160)]
        pub email: String,
        #[not_null]
        #[spyd_type = String(80)]
        pub name: String,
        #[spyd_type = Decimal(12, 2)]
        #[default = Decimal("0.00")]
        pub balance: Decimal,
        #[not_null]
        #[default = Bool(true)]
        pub active: bool,
    }
}

spyd_model! {
    #[collection = "rust_orm_users"]
    #[index(name = "idx_rust_orm_users_name_active", fields = ["name", "active"])]
    pub struct RustOrmUserV2 {
        #[primary]
        #[auto_increment]
        pub id: Option<u64>,
        #[not_null]
        #[unique]
        #[spyd_type = String(160)]
        pub email: String,
        #[not_null]
        #[spyd_type = String(80)]
        pub name: String,
        #[spyd_type = Decimal(12, 2)]
        #[default = Decimal("0.00")]
        pub balance: Decimal,
        #[not_null]
        #[default = Bool(true)]
        pub active: bool,
        #[spyd_type = String(40)]
        #[default = Str("free")]
        pub tier: Option<String>,
    }
}

fn live_dsn() -> Option<String> {
    let address = std::env::var("SPYDDB_ADDRESS").ok()?;
    if address.is_empty() {
        return None;
    }
    let user = std::env::var("SPYDDB_USER").unwrap_or_else(|_| "app".to_owned());
    let token = std::env::var("SPYDDB_TOKEN").unwrap_or_default();
    let mut query = Vec::new();
    if let Ok(tls) = std::env::var("SPYDDB_TLS") {
        query.push(format!("tls={tls}"));
    }
    if let Ok(ca) = std::env::var("SPYDDB_CA") {
        query.push(format!("ca={ca}"));
    }
    if let Ok(name) = std::env::var("SPYDDB_SERVER_NAME") {
        query.push(format!("server_name={name}"));
    }
    let suffix = if query.is_empty() {
        String::new()
    } else {
        format!("?{}", query.join("&"))
    };
    Some(format!("spydwire://{user}:{token}@{address}{suffix}"))
}

struct CleanupGuard<'a>(&'a mut Client);

impl Drop for CleanupGuard<'_> {
    fn drop(&mut self) {
        for col in [
            "rust_orm_users",
            "rust_orm_mig_notes",
            SCHEMA_COLLECTION,
            MIGRATIONS_COLLECTION,
        ] {
            if let Ok(q) = quote_identifier(col) {
                let _ = self
                    .0
                    .execute(&format!("drop collection if exists {q}"), &[]);
            }
        }
    }
}

#[test]
fn orm_crud_queries_prepared_transactions_sync_and_migrations_over_tls() {
    let Some(dsn) = live_dsn() else {
        eprintln!("SKIP: SPYDDB_ADDRESS is not set");
        return;
    };

    let mut admin = Client::connect(&dsn).expect("connect admin client");
    for col in [
        "rust_orm_users",
        "rust_orm_mig_notes",
        SCHEMA_COLLECTION,
        MIGRATIONS_COLLECTION,
    ] {
        let q = quote_identifier(col).unwrap();
        admin
            .execute(&format!("drop collection if exists {q}"), &[])
            .unwrap();
    }
    let _guard = CleanupGuard(&mut admin);

    let mut db = Database::connect(&dsn).expect("connect Database pool");
    db.ping().expect("ping");

    // 1. create_all (idempotent) + CRUD
    db.create_all(&[RustOrmUser::schema()]).expect("create_all");
    db.create_all(&[RustOrmUser::schema()])
        .expect("idempotent create_all");

    let ada = db
        .create(&RustOrmUser {
            id: None,
            email: "ada@example.test".to_owned(),
            name: "Ada".to_owned(),
            balance: "12.50".parse().unwrap(),
            active: true,
        })
        .expect("create Ada");
    let ada_id = ada.id.expect("auto_increment id populated by returning");

    let grace = db
        .create(&RustOrmUser {
            id: None,
            email: "grace@example.test".to_owned(),
            name: "Grace".to_owned(),
            balance: "25.00".parse().unwrap(),
            active: true,
        })
        .expect("create Grace");
    assert!(grace.id.is_some());

    let fetched = db.get::<RustOrmUser>(ada_id).unwrap().expect("get Ada");
    assert_eq!(fetched.email, "ada@example.test");
    assert_eq!(fetched.balance, "12.50".parse::<Decimal>().unwrap());

    // 2. Typed queries, ordering, aggregates, update & save
    let matches = db
        .query::<RustOrmUser>()
        .filter(
            RustOrmUser::active()
                .eq(true)
                .unwrap()
                .and(RustOrmUser::balance().gte("15.00").unwrap()),
        )
        .order_by(RustOrmUser::id().desc().unwrap())
        .all()
        .expect("filtered query");
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].name, "Grace");

    let agg_rows = db
        .query::<RustOrmUser>()
        .group_by(&["active"])
        .aggregate(count().as_alias("n"))
        .aggregate(sum(RustOrmUser::balance()).unwrap().as_alias("total"))
        .rows()
        .expect("aggregate rows");
    assert_eq!(agg_rows.len(), 1);
    assert_eq!(agg_rows[0].get("n"), Some(&Value::U64(2)));

    let mut ada_updated = fetched;
    ada_updated.balance = "30.00".parse().unwrap();
    let saved = db.save(&ada_updated).expect("save Ada");
    assert_eq!(saved.balance, "30.00".parse::<Decimal>().unwrap());

    // 3. PreparedQuery + DDL invalidation auto-reprepare via additive sync
    let mut prep = PreparedQuery::<RustOrmUser>::prepare_filtered(&mut db, "`email` == $1", None)
        .expect("prepare");
    // Additive sync adds `tier` column, triggering statement_expired on existing prepared handles
    let changes = db
        .sync(&[RustOrmUserV2::schema()], SyncOptions::default())
        .expect("additive sync");
    assert!(!changes.is_empty());

    let re_prepared = prep
        .query(&mut db, &["ada@example.test".into_spyd_value().unwrap()])
        .expect("auto-reprepare query after DDL");
    assert_eq!(re_prepared.len(), 1);
    assert_eq!(re_prepared[0].name, "Ada");
    assert!(prep.close(&mut db).unwrap());

    let v2_rows = db
        .query::<RustOrmUserV2>()
        .filter(RustOrmUserV2::email().eq("ada@example.test").unwrap())
        .all()
        .expect("query V2 after sync");
    assert_eq!(v2_rows.len(), 1);
    assert_eq!(v2_rows[0].tier.as_deref(), Some("free"));

    // 4. Upsert + interactive transactions (commit, explicit rollback, and Drop auto-rollback)
    let upserted = db
        .upsert(
            &RustOrmUserV2 {
                id: None,
                email: "ada@example.test".to_owned(),
                name: "Ada Lovelace".to_owned(),
                balance: "45.00".parse().unwrap(),
                active: true,
                tier: Some("pro".to_owned()),
            },
            &["email"],
        )
        .expect("upsert");
    assert_eq!(upserted.name, "Ada Lovelace");

    // Explicit rollback inside closure (returning Err rolls back cleanly)
    let tx_err: Result<(), Error> = db.transaction(|tx: &mut Transaction<'_>| {
        tx.create(&RustOrmUserV2 {
            id: None,
            email: "rolledback@example.test".to_owned(),
            name: "RolledBack".to_owned(),
            balance: "1.00".parse().unwrap(),
            active: false,
            tier: None,
        })?;
        Err(Error::Value("abort tx".to_owned()))
    });
    assert!(tx_err.is_err());
    assert!(
        db.query::<RustOrmUserV2>()
            .filter(
                RustOrmUserV2::email()
                    .eq("rolledback@example.test")
                    .unwrap()
            )
            .first()
            .unwrap()
            .is_none()
    );

    // Drop auto-rollback when transaction handle leaves scope uncommitted
    {
        let mut tx = db.begin().expect("begin");
        tx.create(&RustOrmUserV2 {
            id: None,
            email: "dropped@example.test".to_owned(),
            name: "Dropped".to_owned(),
            balance: "1.00".parse().unwrap(),
            active: false,
            tier: None,
        })
        .expect("insert in tx before drop");
    }
    assert!(
        db.query::<RustOrmUserV2>()
            .filter(RustOrmUserV2::email().eq("dropped@example.test").unwrap())
            .first()
            .unwrap()
            .is_none()
    );

    // Commit
    let committed = db
        .transaction(|tx| {
            tx.create(&RustOrmUserV2 {
                id: None,
                email: "committed@example.test".to_owned(),
                name: "Committed".to_owned(),
                balance: "9.99".parse().unwrap(),
                active: true,
                tier: Some("team".to_owned()),
            })
        })
        .expect("commit tx");
    assert_eq!(db.query::<RustOrmUserV2>().count().expect("count"), 3);

    // Delete committed record
    assert_eq!(db.delete(&committed).expect("delete"), 1);

    // 5. Migrations: up, tamper rejection, down
    let migrations = [Migration::new(
        "0001_notes",
        ["create collection rust_orm_mig_notes { id: u64 primary, body: text }"],
        ["drop collection if exists rust_orm_mig_notes"],
    )];
    let ran = db.migrator().up(&migrations, None).expect("migrations up");
    assert_eq!(ran, vec!["0001_notes"]);

    let tampered = [Migration::new(
        "0001_notes",
        ["create collection rust_orm_mig_notes { id: u64 primary, body: string(20) }"],
        ["drop collection if exists rust_orm_mig_notes"],
    )];
    assert!(db.migrator().up(&tampered, None).is_err());

    let reverted = db.migrator().down(&migrations, 1).expect("migrations down");
    assert_eq!(reverted, vec!["0001_notes"]);
}
