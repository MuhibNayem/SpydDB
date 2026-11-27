//! Live TLS integration tests for native Tokio `AsyncClient`, `AsyncPool`, and async ORM.
//!
//! Skips cleanly when `SPYDDB_ADDRESS` is unset so `cargo test --features async` passes offline.

#![cfg(feature = "async")]

use spyd_core::types::datum::Value;
use spyd_rust_driver::orm::{
    AsyncDatabase, AsyncPreparedQuery, AsyncTransaction, Decimal, IntoSpydValue,
    MIGRATIONS_COLLECTION, Migration, Model, SCHEMA_COLLECTION, SyncOptions, count,
    quote_identifier, sum,
};
use spyd_rust_driver::{AsyncPool, Client, Error, spyd_model};

spyd_model! {
    #[collection = "rust_async_orm_users"]
    #[index(name = "idx_rust_async_orm_users_name_active", fields = ["name", "active"])]
    pub struct RustAsyncUser {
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
    #[collection = "rust_async_orm_users"]
    #[index(name = "idx_rust_async_orm_users_name_active", fields = ["name", "active"])]
    pub struct RustAsyncUserV2 {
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

struct SyncCleanupGuard(String);

impl Drop for SyncCleanupGuard {
    fn drop(&mut self) {
        if let Ok(mut client) = Client::connect(&self.0) {
            for col in [
                "rust_async_raw",
                "rust_async_orm_users",
                "rust_async_mig_notes",
                SCHEMA_COLLECTION,
                MIGRATIONS_COLLECTION,
            ] {
                if let Ok(q) = quote_identifier(col) {
                    let _ = client.execute(&format!("drop collection if exists {q}"), &[]);
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_driver_pool_and_orm_end_to_end_over_tls() {
    let Some(dsn) = live_dsn() else {
        eprintln!("SKIP: SPYDDB_ADDRESS is not set");
        return;
    };

    {
        let mut admin = Client::connect(&dsn).expect("connect admin client");
        for col in [
            "rust_async_raw",
            "rust_async_orm_users",
            "rust_async_mig_notes",
            SCHEMA_COLLECTION,
            MIGRATIONS_COLLECTION,
        ] {
            let q = quote_identifier(col).unwrap();
            admin
                .execute(&format!("drop collection if exists {q}"), &[])
                .unwrap();
        }
    }
    let _guard = SyncCleanupGuard(dsn.clone());

    // 1. Raw AsyncPool concurrency over TLS SPD2
    let raw_pool = AsyncPool::new(&dsn, 8, 8).expect("raw async pool");
    raw_pool.ping().await.expect("raw async ping");
    raw_pool
        .execute("create collection rust_async_raw { id: u64 primary }", &[])
        .await
        .expect("create rust_async_raw");
    raw_pool
        .execute(
            "rust_async_raw | insert [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }, { id: 5 }, { id: 6 }, { id: 7 }, { id: 8 }]",
            &[],
        )
        .await
        .expect("seed rust_async_raw");
    let mut raw_handles = Vec::new();
    for i in 1..=8u64 {
        let pool = raw_pool.clone();
        raw_handles.push(tokio::spawn(async move {
            let rows = pool
                .query(
                    "rust_async_raw | where id == $1 | pick id",
                    &[Value::U64(i)],
                )
                .await
                .unwrap();
            assert_eq!(rows, vec![vec![Value::U64(i)]]);
        }));
    }
    for handle in raw_handles {
        handle.await.unwrap();
    }

    // 2. AsyncDatabase ORM schema + CRUD + parallel spawned reads
    let db = AsyncDatabase::connect(&dsn).expect("connect AsyncDatabase");
    db.ping().await.expect("db ping");

    db.create_all(&[RustAsyncUser::schema()])
        .await
        .expect("create_all");
    db.create_all(&[RustAsyncUser::schema()])
        .await
        .expect("idempotent create_all");

    let ada = db
        .create(&RustAsyncUser {
            id: None,
            email: "ada-async@example.test".to_owned(),
            name: "Ada".to_owned(),
            balance: "12.50".parse().unwrap(),
            active: true,
        })
        .await
        .expect("create Ada");
    let ada_id = ada.id.expect("auto_increment id populated");

    let grace = db
        .create(&RustAsyncUser {
            id: None,
            email: "grace-async@example.test".to_owned(),
            name: "Grace".to_owned(),
            balance: "25.00".parse().unwrap(),
            active: true,
        })
        .await
        .expect("create Grace");
    assert!(grace.id.is_some());

    // Concurrent tokio::spawn ORM queries sharing `AsyncDatabase` (`Send` futures proved at compile time)
    let mut query_tasks = Vec::new();
    for _ in 0..6 {
        let task_db = db.clone();
        query_tasks.push(tokio::spawn(async move {
            let u = task_db.require::<RustAsyncUser>(ada_id).await.unwrap();
            assert_eq!(u.email, "ada-async@example.test");
            let count_active = task_db
                .query::<RustAsyncUser>()
                .filter(RustAsyncUser::active().eq(true).unwrap())
                .count()
                .await
                .unwrap();
            assert_eq!(count_active, 2);
        }));
    }
    for task in query_tasks {
        task.await.unwrap();
    }

    // Aggregates & typed query filters
    let agg_rows = db
        .query::<RustAsyncUser>()
        .group_by(&["active"])
        .aggregate(count().as_alias("n"))
        .aggregate(sum(RustAsyncUser::balance()).unwrap().as_alias("total"))
        .rows()
        .await
        .expect("async aggregate rows");
    assert_eq!(agg_rows.len(), 1);
    assert_eq!(agg_rows[0].get("n"), Some(&Value::U64(2)));

    let mut ada_updated = db.require::<RustAsyncUser>(ada_id).await.unwrap();
    ada_updated.balance = "30.00".parse().unwrap();
    let saved = db.save(&ada_updated).await.expect("save Ada");
    assert_eq!(saved.balance, "30.00".parse::<Decimal>().unwrap());

    // 3. AsyncPreparedQuery + DDL invalidation auto-reprepare via additive sync
    let mut exec = &db;
    let mut prep =
        AsyncPreparedQuery::<RustAsyncUser>::prepare_filtered(&mut exec, "`email` == $1", None)
            .await
            .expect("prepare");

    let changes = db
        .sync(&[RustAsyncUserV2::schema()], SyncOptions::default())
        .await
        .expect("additive sync");
    assert!(!changes.is_empty());

    let re_prepared = prep
        .query(
            &mut exec,
            &["ada-async@example.test".into_spyd_value().unwrap()],
        )
        .await
        .expect("auto-reprepare query after DDL");
    assert_eq!(re_prepared.len(), 1);
    assert_eq!(re_prepared[0].name, "Ada");
    assert!(prep.close(&mut exec).await.unwrap());

    // 4. Upsert + interactive AsyncTransaction (Err rollback, uncommitted Drop, Commit)
    let upserted = db
        .upsert(
            &RustAsyncUserV2 {
                id: None,
                email: "ada-async@example.test".to_owned(),
                name: "Ada Lovelace".to_owned(),
                balance: "45.00".parse().unwrap(),
                active: true,
                tier: Some("pro".to_owned()),
            },
            &["email"],
        )
        .await
        .expect("upsert");
    assert_eq!(upserted.name, "Ada Lovelace");

    let tx_err: Result<(), Error> = db
        .transaction(|tx: &mut AsyncTransaction| {
            Box::pin(async move {
                tx.create(&RustAsyncUserV2 {
                    id: None,
                    email: "rolledback-async@example.test".to_owned(),
                    name: "RolledBack".to_owned(),
                    balance: "1.00".parse().unwrap(),
                    active: false,
                    tier: None,
                })
                .await?;
                Err(Error::Value("abort async tx".to_owned()))
            })
        })
        .await;
    assert!(tx_err.is_err());
    assert!(
        db.query::<RustAsyncUserV2>()
            .filter(
                RustAsyncUserV2::email()
                    .eq("rolledback-async@example.test")
                    .unwrap()
            )
            .first()
            .await
            .unwrap()
            .is_none()
    );

    // Uncommitted AsyncTransaction dropped without commit closes socket dirty -> server rolls back
    {
        let mut tx = db.begin().await.expect("begin");
        tx.create(&RustAsyncUserV2 {
            id: None,
            email: "dropped-async@example.test".to_owned(),
            name: "Dropped".to_owned(),
            balance: "1.00".parse().unwrap(),
            active: false,
            tier: None,
        })
        .await
        .expect("insert in tx before drop");
    }
    assert!(
        db.query::<RustAsyncUserV2>()
            .filter(
                RustAsyncUserV2::email()
                    .eq("dropped-async@example.test")
                    .unwrap()
            )
            .first()
            .await
            .unwrap()
            .is_none()
    );

    let committed = db
        .transaction(|tx| {
            Box::pin(async move {
                tx.create(&RustAsyncUserV2 {
                    id: None,
                    email: "committed-async@example.test".to_owned(),
                    name: "Committed".to_owned(),
                    balance: "9.99".parse().unwrap(),
                    active: true,
                    tier: Some("team".to_owned()),
                })
                .await
            })
        })
        .await
        .expect("commit tx");
    assert_eq!(
        db.query::<RustAsyncUserV2>().count().await.expect("count"),
        3
    );
    assert_eq!(db.delete(&committed).await.expect("delete"), 1);

    // 5. AsyncMigrator: up, tamper rejection, down
    let migrations = [Migration::new(
        "0001_async_notes",
        ["create collection rust_async_mig_notes { id: u64 primary, body: text }"],
        ["drop collection if exists rust_async_mig_notes"],
    )];
    let ran = db
        .migrator()
        .up(&migrations, None)
        .await
        .expect("migrations up");
    assert_eq!(ran, vec!["0001_async_notes"]);

    let tampered = [Migration::new(
        "0001_async_notes",
        ["create collection rust_async_mig_notes { id: u64 primary, body: string(20) }"],
        ["drop collection if exists rust_async_mig_notes"],
    )];
    assert!(db.migrator().up(&tampered, None).await.is_err());

    let reverted = db
        .migrator()
        .down(&migrations, 1)
        .await
        .expect("migrations down");
    assert_eq!(reverted, vec!["0001_async_notes"]);
}
