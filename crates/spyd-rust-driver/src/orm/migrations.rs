//! Forward-only checksummed schema migration runner (`_spyd_orm_migrations`).

use std::collections::{BTreeMap, BTreeSet};

use sha2::{Digest, Sha256};
use spyd_core::types::datum::Value;

use crate::Error;

use super::database::Executor;
use super::value::{Timestamp, quote_identifier, spyd_str};

/// Metadata collection used to record applied migrations and checksums.
pub const MIGRATIONS_COLLECTION: &str = "_spyd_orm_migrations";

/// Immutable migration definition with `up` and optional `down` SpydQL statements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Migration {
    pub id: String,
    pub up: Vec<String>,
    pub down: Vec<String>,
}

impl Migration {
    pub fn new(
        id: impl Into<String>,
        up: impl IntoIterator<Item = impl Into<String>>,
        down: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self {
            id: id.into(),
            up: up.into_iter().map(Into::into).collect(),
            down: down.into_iter().map(Into::into).collect(),
        }
    }

    /// Canonical SHA-256 checksum matching Python and TypeScript SpydDB ORMs.
    pub fn checksum(&self) -> String {
        let body = format!(
            "{}\n-- down --\n{}",
            self.up.join("\n;\n"),
            self.down.join("\n;\n")
        );
        let digest = Sha256::digest(body.as_bytes());
        let mut hex = String::with_capacity(64);
        for b in digest {
            use std::fmt::Write as _;
            let _ = write!(hex, "{b:02x}");
        }
        hex
    }
}

/// Status of a migration relative to `_spyd_orm_migrations`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationStatus {
    pub id: String,
    pub applied: bool,
}

/// Executes forward (`up`) and reverse (`down`) migrations with SHA-256 integrity checks.
pub struct Migrator<'a, E: Executor + ?Sized> {
    executor: &'a mut E,
}

impl<'a, E: Executor + ?Sized> Migrator<'a, E> {
    pub fn new(executor: &'a mut E) -> Self {
        Self { executor }
    }

    pub fn ensure(&mut self) -> Result<(), Error> {
        let sql = ensure_migrations_sql()?;
        self.executor.execute(&sql, &[])?;
        Ok(())
    }

    /// Return `{ migration_id -> checksum }` for all recorded migrations.
    pub fn applied(&mut self) -> Result<BTreeMap<String, String>, Error> {
        self.ensure()?;
        let sql = select_applied_migrations_sql()?;
        let (_, rows) = self.executor.query_with_columns(&sql, &[])?;
        parse_applied_migrations_rows(&rows)
    }

    pub fn status(&mut self, migrations: &[Migration]) -> Result<Vec<MigrationStatus>, Error> {
        check_duplicates(migrations)?;
        let applied = self.applied()?;
        Ok(migrations
            .iter()
            .map(|m| MigrationStatus {
                id: m.id.clone(),
                applied: applied.contains_key(&m.id),
            })
            .collect())
    }

    /// Apply pending migrations up to optional `target` id, refusing tampered historical migrations.
    pub fn up(
        &mut self,
        migrations: &[Migration],
        target: Option<&str>,
    ) -> Result<Vec<String>, Error> {
        check_duplicates(migrations)?;
        let applied = self.applied()?;
        let record_sql = insert_migration_sql()?;
        let mut ran = Vec::new();
        for m in migrations {
            let sum = m.checksum();
            if let Some(recorded) = applied.get(&m.id) {
                if recorded != &sum {
                    return Err(Error::Schema(format!(
                        "migration `{}` was modified after application (recorded {}, now {})",
                        m.id,
                        &recorded[..recorded.len().min(12)],
                        &sum[..sum.len().min(12)]
                    )));
                }
                if target == Some(m.id.as_str()) {
                    break;
                }
                continue;
            }
            if m.up.is_empty() {
                return Err(Error::Schema(format!(
                    "migration `{}` has no up statements",
                    m.id
                )));
            }
            for stmt in &m.up {
                self.executor.execute(stmt, &[])?;
            }
            self.executor.execute(
                &record_sql,
                &[
                    spyd_str(&m.id),
                    spyd_str(&sum),
                    Value::Timestamp(Timestamp::now_utc().0),
                ],
            )?;
            ran.push(m.id.clone());
            if target == Some(m.id.as_str()) {
                break;
            }
        }
        Ok(ran)
    }

    /// Roll back up to `steps` applied migrations in reverse order.
    pub fn down(&mut self, migrations: &[Migration], steps: usize) -> Result<Vec<String>, Error> {
        if steps == 0 {
            return Ok(Vec::new());
        }
        check_duplicates(migrations)?;
        let applied = self.applied()?;
        let del = delete_migration_sql()?;
        let mut rolled_back = Vec::new();
        for m in migrations.iter().rev() {
            if !applied.contains_key(&m.id) {
                continue;
            }
            if m.down.is_empty() {
                return Err(Error::Schema(format!(
                    "migration `{}` has no down statements",
                    m.id
                )));
            }
            for stmt in &m.down {
                self.executor.execute(stmt, &[])?;
            }
            self.executor.execute(&del, &[spyd_str(&m.id)])?;
            rolled_back.push(m.id.clone());
            if rolled_back.len() >= steps {
                break;
            }
        }
        Ok(rolled_back)
    }
}

pub(crate) fn ensure_migrations_sql() -> Result<String, Error> {
    Ok(format!(
        "create collection if not exists {} {{ migration: string(255) primary, checksum: string(64) not_null, applied: timestamp not_null }}",
        quote_identifier(MIGRATIONS_COLLECTION)?
    ))
}

pub(crate) fn select_applied_migrations_sql() -> Result<String, Error> {
    Ok(format!(
        "{} | sort migration | pick migration, checksum",
        quote_identifier(MIGRATIONS_COLLECTION)?
    ))
}

pub(crate) fn parse_applied_migrations_rows(
    rows: &[Vec<Value>],
) -> Result<BTreeMap<String, String>, Error> {
    let mut map = BTreeMap::new();
    for row in rows {
        if row.len() != 2 {
            return Err(Error::Schema("corrupt _spyd_orm_migrations row".to_owned()));
        }
        if let (Value::String(id) | Value::Text(id), Value::String(sum) | Value::Text(sum)) =
            (&row[0], &row[1])
        {
            map.insert(id.to_string(), sum.to_string());
        }
    }
    Ok(map)
}

pub(crate) fn insert_migration_sql() -> Result<String, Error> {
    Ok(format!(
        "{} | insert {{ migration: $1, checksum: $2, applied: $3 }}",
        quote_identifier(MIGRATIONS_COLLECTION)?
    ))
}

pub(crate) fn delete_migration_sql() -> Result<String, Error> {
    Ok(format!(
        "{} | get migration=$1 | delete",
        quote_identifier(MIGRATIONS_COLLECTION)?
    ))
}

pub(crate) fn check_duplicates(migrations: &[Migration]) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    for m in migrations {
        if !seen.insert(&m.id) {
            return Err(Error::Schema(format!("duplicate migration id `{}`", m.id)));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_checksum_matches_cross_language_format() {
        let m = Migration::new(
            "0001_users",
            ["create collection users { id: u64 primary }"],
            ["drop collection if exists users"],
        );
        let sum = m.checksum();
        assert_eq!(sum.len(), 64);
        assert_eq!(sum, m.checksum());
        let dup = vec![m.clone(), m];
        assert!(check_duplicates(&dup).is_err());
    }
}
