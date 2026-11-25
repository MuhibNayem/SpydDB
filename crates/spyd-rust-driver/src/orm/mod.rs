//! Native type-safe Rust ORM for SpydDB built directly over SpydWire `SPD2`.
//!
//! ```no_run
//! use spyd_rust_driver::orm::{Database, Decimal, Model, SyncOptions};
//! use spyd_rust_driver::spyd_model;
//!
//! spyd_model! {
//!     #[collection = "users"]
//!     pub struct User {
//!         #[primary]
//!         #[auto_increment]
//!         pub id: Option<u64>,
//!         #[not_null]
//!         #[unique]
//!         #[spyd_type = String(160)]
//!         pub email: String,
//!         #[not_null]
//!         #[spyd_type = String(80)]
//!         pub name: String,
//!         #[spyd_type = Decimal(12, 2)]
//!         pub balance: Decimal,
//!         #[not_null]
//!         #[default = Bool(true)]
//!         pub active: bool,
//!     }
//! }
//!
//! # fn main() -> Result<(), spyd_rust_driver::Error> {
//! let mut db = Database::connect("spydwire://127.0.0.1:5433?token=...")?;
//! db.sync(&[User::schema()], SyncOptions::default())?;
//! let user = db.create(&User {
//!     id: None,
//!     email: "ada@example.test".to_owned(),
//!     name: "Ada".to_owned(),
//!     balance: "12.50".parse()?,
//!     active: true,
//! })?;
//! let active = db.query::<User>()
//!     .filter(User::active().eq(true)?)
//!     .order_by(User::id().asc()?)
//!     .limit(10)
//!     .all()?;
//! # let _ = (user, active);
//! # Ok(())
//! # }
//! ```

#[cfg(feature = "async")]
pub mod async_db;
pub mod database;
pub mod expr;
pub mod migrations;
pub mod model;
pub mod query;
pub mod schema;
pub mod value;

pub use spyd_core::types::datum::Value;

#[cfg(feature = "async")]
pub use async_db::{
    AsyncBoundQuery, AsyncDatabase, AsyncExecutor, AsyncMigrator, AsyncPreparedQuery,
    AsyncSchemaManager, AsyncTransaction,
};
pub use database::{Database, Executor, Transaction};
pub use expr::{
    Aggregate, Arg, Assignment, Binder, BoundParam, Col, CompatibleParam, Expr, NullsOrder,
    Operand, Order, abs, avg, coalesce, concat, contains, count, count_col, count_distinct,
    ends_with, func, length, lower, max, min, now, round, starts_with, sum, upper,
};
pub use migrations::{MIGRATIONS_COLLECTION, Migration, MigrationStatus, Migrator};
pub use model::Model;
pub use query::{BoundQuery, PreparedQuery, Query};
pub use schema::{
    DefaultValue, FieldDef, FieldType, IndexDef, IndexKind, ModelSchema, SCHEMA_COLLECTION,
    SchemaChange, SchemaManager, SyncOptions, diff_schema,
};
pub use value::{
    Date, Decimal, EnumOrdinal, FromSpydValue, GeoPoint, IntoSpydValue, Timestamp, UuidBytes,
    Vector, quote_identifier, quote_string,
};
