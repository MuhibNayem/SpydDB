//! Batched adjustments of a signed integer balance on one primary key.
use std::fmt::Write;

use spyd_core::SpydResult;
use spyd_core::error::QueryError;
use spyd_core::types::datum::{DataType, Value};

use crate::database::Database;
use crate::security::Session;

impl Database {
    /// Apply a batch of signed deltas to one i64 field in one atomic write.
    ///
    /// Every prefix of the batch must keep the balance within `bounds`.
    /// Returns false when the row does not exist, is hidden by a row policy,
    /// or cannot satisfy the bounds. A rejected batch does not change the row.
    /// The normal update path enforces authorization and constraints. Competing
    /// writes queue on the primary key. Update triggers and field masks are
    /// refused because they can change the balance the bounds were checked on.
    /// The batch is one logical update and produces one version.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_balance_deltas(
        &self,
        session: &Session,
        collection: &str,
        primary: &[Value],
        field: &str,
        deltas: &[i64],
        bounds: std::ops::RangeInclusive<i64>,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SpydResult<bool> {
        if deltas.is_empty() || deltas.len() > 65_536 || bounds.is_empty() {
            return Err(QueryError::TypeError(
                "a balance batch needs 1 to 65536 deltas and a valid range".into(),
            )
            .into());
        }
        let mut total = 0i128;
        let mut minimum = 0i128;
        let mut maximum = 0i128;
        for delta in deltas {
            total += i128::from(*delta);
            minimum = minimum.min(total);
            maximum = maximum.max(total);
        }
        let lower = i128::from(*bounds.start()) - minimum;
        let upper = i128::from(*bounds.end()) - maximum;
        if lower > upper {
            return Ok(false);
        }
        let total = i64::try_from(total).map_err(|_| {
            QueryError::TypeError("the combined balance delta must fit in i64".into())
        })?;
        self.run_balance_update(
            session,
            collection,
            primary,
            field,
            total,
            lower as i64,
            upper as i64,
            cancellation,
        )
    }
}

/// The SQL and SpydQL scalar used inside an ordinary point UPDATE. The
/// normal query authorizer still sees every input column and the assignment.
pub(crate) fn evaluate(values: &[Value]) -> SpydResult<Value> {
    fn integer(value: &Value) -> SpydResult<i64> {
        match crate::types::coerce(value, &DataType::I64)? {
            Value::I64(value) => Ok(value),
            _ => {
                Err(QueryError::TypeError("balance_delta requires non-null integers".into()).into())
            }
        }
    }
    let [balance, minimum, maximum, deltas @ ..] = values else {
        return Err(
            QueryError::TypeError("balance_delta needs a balance and two bounds".into()).into(),
        );
    };
    if deltas.is_empty() || deltas.len() > 1024 {
        return Err(QueryError::TypeError("balance_delta needs 1 to 1024 deltas".into()).into());
    }
    let mut balance = integer(balance)?;
    let bounds = integer(minimum)?..=integer(maximum)?;
    if !bounds.contains(&balance) {
        return Err(QueryError::Execution("balance is outside the requested bounds".into()).into());
    }
    for delta in deltas {
        balance = balance
            .checked_add(integer(delta)?)
            .filter(|balance| bounds.contains(balance))
            .ok_or_else(|| {
                QueryError::Execution("a balance delta would cross the requested bounds".into())
            })?;
    }
    Ok(Value::I64(balance))
}

/// Build only a parametrized ordinary update. Names come from the schema and
/// are quoted as identifiers. No caller-supplied text becomes executable.
pub(crate) fn update_source(
    schema: &crate::catalog::CollectionSchema,
    field: &str,
    primary_len: usize,
) -> SpydResult<String> {
    if schema.primary_key.len() != primary_len {
        return Err(QueryError::TypeError(
            "balance updates require the complete primary key".into(),
        )
        .into());
    }
    let balance = schema
        .live_fields()
        .find(|item| item.name == field)
        .ok_or_else(|| QueryError::FieldNotFound {
            collection: schema.name.clone(),
            field: field.into(),
        })?;
    if balance.data_type != DataType::I64 || schema.primary_key.contains(&balance.id) {
        return Err(QueryError::TypeError(
            "the balance must be an i64 field outside the primary key".into(),
        )
        .into());
    }
    let quote = |name: &str| format!("`{}`", name.replace('`', "``"));
    let mut source = format!("{}.{} | get ", quote(&schema.schema), quote(&schema.name));
    for (position, id) in schema.primary_key.iter().enumerate() {
        let key = schema
            .live_fields()
            .find(|item| item.id == *id)
            .ok_or_else(|| QueryError::TypeError("the primary key field is missing".into()))?;
        if position != 0 {
            source.push_str(", ");
        }
        write!(source, "{}=${}", quote(&key.name), position + 1).expect("writing to a String");
    }
    let field = quote(field);
    write!(
        source,
        " | where {field} >= ${} and {field} <= ${} | set {{ {field}: {field} + ${} }}",
        primary_len + 1,
        primary_len + 2,
        primary_len + 3
    )
    .expect("writing to a String");
    Ok(source)
}
