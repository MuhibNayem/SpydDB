# SpydDB Official Rust Driver & ORM (`spyd-rust-driver`)

The official Rust driver and type-safe ORM for SpydDB, speaking **SpydWire v2 (`SPD2`)** binary framing with transparent `SPD1` JSON compatibility, TLS 1.2/1.3 (via `rustls`), connection pooling, prepared statements, and interactive RAII transactions. Synchronous by default (`default = []`), with opt-in non-blocking `tokio` + `tokio-rustls` async support (`features = ["async"]`).

## Server Docker Image

Run the SpydDB server from Docker Hub ([`nayem7663/spyddb`](https://hub.docker.com/r/nayem7663/spyddb)):

```sh
docker pull nayem7663/spyddb:0.1.0
```

## Raw Driver (`SPD2` + TLS)

```rust
use spyd_core::types::datum::Value;
use spyd_rust_driver::Client;

let mut client = Client::connect(
    "spydwire://app:YOUR_TOKEN@127.0.0.1:5433?tls=1&ca=/path/ca.crt&server_name=localhost",
)?;
let mut stmt = client.prepare("users | where active == $1 | pick id, email")?;
let rows = client.query_prepared(stmt.id, &[Value::Bool(true)])?;
client.close_prepared(stmt.id)?;
```

## Native Rust ORM (`spyd_rust_driver::orm`)

```rust
use spyd_rust_driver::orm::{Database, Decimal, Model, SyncOptions};
use spyd_rust_driver::spyd_model;

spyd_model! {
    #[collection = "users"]
    pub struct User {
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
        pub balance: Decimal,
        #[not_null]
        #[default = Bool(true)]
        pub active: bool,
    }
}

let mut db = Database::connect("spydwire://app:YOUR_TOKEN@127.0.0.1:5433?tls=1&ca=ca.crt&server_name=localhost")?;
db.create_all(&[User::schema()])?;

let user = db.create(&User {
    id: None,
    email: "ada@example.test".to_owned(),
    name: "Ada".to_owned(),
    balance: "12.50".parse()?,
    active: true,
})?;

let active_users = db
    .query::<User>()
    .filter(User::active().eq(true)?)
    .order_by(User::id().asc()?)
    .limit(20)
    .all()?;

db.transaction(|tx| {
    let mut updated = user.clone();
    updated.balance = "25.00".parse()?;
    tx.save(&updated)
})?;
```

## Async Driver & ORM (Tokio, `features = ["async"]`)

Enable the `async` feature in `Cargo.toml` for true non-blocking `tokio` + `tokio-rustls` I/O over `SPD2`:

```toml
[dependencies]
spyd-rust-driver = { version = "0.1.0", features = ["async"] }
```

```rust
use spyd_rust_driver::AsyncPool;
use spyd_rust_driver::orm::{AsyncDatabase, Decimal, Model};

let db = AsyncDatabase::connect(
    "spydwire://app:YOUR_TOKEN@127.0.0.1:5433?tls=1&ca=ca.crt&server_name=localhost",
)?;
db.create_all(&[User::schema()]).await?;

let user = db.create(&User {
    id: None,
    email: "ada@example.test".to_owned(),
    name: "Ada".to_owned(),
    balance: "12.50".parse()?,
    active: true,
}).await?;

let active_users = db
    .query::<User>()
    .filter(User::active().eq(true)?)
    .order_by(User::id().asc()?)
    .limit(20)
    .all()
    .await?;

db.transaction(|tx| Box::pin(async move {
    let mut updated = user.clone();
    updated.balance = "25.00".parse()?;
    tx.save(&updated).await
})).await?;

// Raw pooled async queries (`SPD2` + TLS)
let pool = AsyncPool::new("spydwire://app:YOUR_TOKEN@127.0.0.1:5433?tls=1&ca=ca.crt&server_name=localhost", 16, 8)?;
let rows = pool.query("users | where active == $1 | take 5", &[Value::Bool(true)]).await?;
```

## Features
- **`SPD2` Binary Wire Protocol**: `TCP_NODELAY`, single-buffer coalesced writes, 64 KiB read buffering, and fail-closed binary validation.
- **Sync + Opt-in Native Async (`features = ["async"]`)**: Zero runtime dependencies by default; enable `async` for native `tokio::net::TcpStream` + `tokio_rustls`, semaphore-bounded `AsyncPool`, and `Send`-safe `AsyncDatabase` / `AsyncTransaction`.
- **Type-safe `spyd_model!` & Query Builder**: Compile-time typed columns (`User::email().eq("...")`), decimal precision validation & casts, aggregates, `group by`, and `PreparedQuery<M>` / `AsyncPreparedQuery<M>` with DDL auto-reprepare.
- **Schema Management & Migrations**: `create_all`, drift detection (`diff`, `sync`), and SHA-256 checksummed forward/rollback migrations (`_spyd_orm_schema`, `_spyd_orm_migrations`).
- **Interactive Transactions**: `db.begin()` and `db.transaction(...)` backed by server-side `WireTxHandle` with automatic rollback on `Err` or `Drop`.
