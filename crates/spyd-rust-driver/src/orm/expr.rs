//! Type-safe SpydQL expression, ordering, update assignment, and aggregate builders.

use std::marker::PhantomData;

use spyd_core::types::datum::Value;

use crate::Error;

use super::schema::FieldType;
use super::value::{Decimal, IntoSpydValue, quote_identifier, spyd_str};

/// One parameter value bound into a SpydQL statement, optionally wrapped in `cast($n as ...)`.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundParam {
    pub value: Value,
    pub cast: Option<String>,
}

impl BoundParam {
    pub fn new(value: Value) -> Self {
        Self { value, cast: None }
    }

    pub fn with_cast(value: Value, cast: impl Into<String>) -> Self {
        Self {
            value,
            cast: Some(cast.into()),
        }
    }

    /// Encode a parameter tailored for `field_type` (adding `cast($n as decimal(p, s))` for decimals).
    pub fn for_field(value: Value, field_type: &FieldType) -> Result<Self, Error> {
        match (field_type, &value) {
            (_, Value::Null) => Ok(Self::new(Value::Null)),
            (FieldType::Decimal { precision, scale }, Value::Decimal { mantissa, scale: s }) => {
                let dec = Decimal::new(*mantissa, *s)?;
                dec.validate(*precision, *scale)?;
                Ok(Self::with_cast(
                    spyd_str(&dec.to_string()),
                    format!("decimal({precision}, {scale})"),
                ))
            }
            (FieldType::Decimal { precision, scale }, Value::String(text) | Value::Text(text)) => {
                let dec = Decimal::parse_bounded(text, *precision, *scale)?;
                Ok(Self::with_cast(
                    spyd_str(&dec.to_string()),
                    format!("decimal({precision}, {scale})"),
                ))
            }
            (FieldType::Decimal { precision, scale }, Value::I64(n)) => {
                let dec = Decimal::new(i128::from(*n), 0)?;
                dec.validate(*precision, *scale)?;
                Ok(Self::with_cast(
                    spyd_str(&dec.to_string()),
                    format!("decimal({precision}, {scale})"),
                ))
            }
            (FieldType::Decimal { precision, scale }, Value::U64(n)) => {
                let dec = Decimal::new(i128::from(*n), 0)?;
                dec.validate(*precision, *scale)?;
                Ok(Self::with_cast(
                    spyd_str(&dec.to_string()),
                    format!("decimal({precision}, {scale})"),
                ))
            }
            _ => Ok(Self::new(value)),
        }
    }
}

/// Assigns positional `$1, $2, ...` placeholders for one compiled SpydQL statement.
#[derive(Debug, Default)]
pub struct Binder {
    params: Vec<Value>,
}

impl Binder {
    pub fn new() -> Self {
        Self { params: Vec::new() }
    }

    pub fn bind_param(&mut self, param: &BoundParam) -> String {
        self.params.push(param.value.clone());
        let idx = self.params.len();
        match &param.cast {
            Some(cast) => format!("cast(${idx} as {cast})"),
            None => format!("${idx}"),
        }
    }

    pub fn bind_field_value(
        &mut self,
        value: Value,
        field_type: &FieldType,
    ) -> Result<String, Error> {
        let param = BoundParam::for_field(value, field_type)?;
        Ok(self.bind_param(&param))
    }

    /// Substitute `?` placeholders inside `template` with `$1, $2, ...`.
    pub fn bind_template(
        &mut self,
        template: &str,
        params: &[BoundParam],
    ) -> Result<String, Error> {
        let expected = template.bytes().filter(|&b| b == b'?').count();
        if expected != params.len() {
            return Err(Error::Value(format!(
                "expression has {expected} `?` placeholders but {} bound parameters",
                params.len()
            )));
        }
        let mut out = String::with_capacity(template.len() + params.len() * 4);
        let mut it = params.iter();
        for ch in template.chars() {
            if ch == '?' {
                if let Some(param) = it.next() {
                    out.push_str(&self.bind_param(param));
                }
            } else {
                out.push(ch);
            }
        }
        Ok(out)
    }

    pub fn bind_expr(&mut self, expr: &Expr) -> Result<String, Error> {
        self.bind_template(&expr.template, &expr.params)
    }

    pub fn into_params(self) -> Vec<Value> {
        self.params
    }
}

/// Trait allowing ergonomic binding of Rust values (e.g. `&str` -> `String`, `T` -> `Option<T>`).
pub trait CompatibleParam<ColType> {
    fn into_bound_param(self, field_type: &FieldType) -> Result<BoundParam, Error>;
}

impl<T: IntoSpydValue> CompatibleParam<T> for T {
    fn into_bound_param(self, field_type: &FieldType) -> Result<BoundParam, Error> {
        BoundParam::for_field(self.into_spyd_value()?, field_type)
    }
}

impl CompatibleParam<String> for &str {
    fn into_bound_param(self, field_type: &FieldType) -> Result<BoundParam, Error> {
        BoundParam::for_field(self.into_spyd_value()?, field_type)
    }
}

impl CompatibleParam<Decimal> for &str {
    fn into_bound_param(self, field_type: &FieldType) -> Result<BoundParam, Error> {
        let (p, s) = match field_type {
            FieldType::Decimal { precision, scale } => (*precision, *scale),
            _ => (38, 38),
        };
        let dec = Decimal::parse_bounded(self, p, s)?;
        BoundParam::for_field(dec.into_spyd_value()?, field_type)
    }
}

impl<T: IntoSpydValue> CompatibleParam<Option<T>> for T {
    fn into_bound_param(self, field_type: &FieldType) -> Result<BoundParam, Error> {
        BoundParam::for_field(self.into_spyd_value()?, field_type)
    }
}

impl CompatibleParam<Option<String>> for &str {
    fn into_bound_param(self, field_type: &FieldType) -> Result<BoundParam, Error> {
        BoundParam::for_field(self.into_spyd_value()?, field_type)
    }
}

impl CompatibleParam<Option<String>> for Option<&str> {
    fn into_bound_param(self, field_type: &FieldType) -> Result<BoundParam, Error> {
        BoundParam::for_field(self.into_spyd_value()?, field_type)
    }
}

impl CompatibleParam<Vec<u8>> for &[u8] {
    fn into_bound_param(self, field_type: &FieldType) -> Result<BoundParam, Error> {
        BoundParam::for_field(self.into_spyd_value()?, field_type)
    }
}

impl CompatibleParam<Option<Vec<u8>>> for &[u8] {
    fn into_bound_param(self, field_type: &FieldType) -> Result<BoundParam, Error> {
        BoundParam::for_field(self.into_spyd_value()?, field_type)
    }
}

impl CompatibleParam<Option<Decimal>> for &str {
    fn into_bound_param(self, field_type: &FieldType) -> Result<BoundParam, Error> {
        <&str as CompatibleParam<Decimal>>::into_bound_param(self, field_type)
    }
}

/// Composable SpydQL predicate or value expression using `?` placeholders.
#[derive(Debug, Clone, PartialEq)]
pub struct Expr {
    pub(crate) template: String,
    pub(crate) params: Vec<BoundParam>,
}

impl Expr {
    /// Construct a validated raw SpydQL expression fragment with `?` placeholders.
    pub fn raw(template: impl Into<String>, params: Vec<BoundParam>) -> Result<Self, Error> {
        let template = template.into();
        let expected = template.bytes().filter(|&b| b == b'?').count();
        if expected != params.len() {
            return Err(Error::Value(format!(
                "expression `{template}` has {expected} `?` placeholders and {} values",
                params.len()
            )));
        }
        Ok(Self { template, params })
    }

    pub fn template(&self) -> &str {
        &self.template
    }

    pub fn params(&self) -> &[BoundParam] {
        &self.params
    }

    /// Logical conjunction (`(self) and (other)`).
    pub fn and(mut self, mut other: Self) -> Self {
        self.template = format!("({}) and ({})", self.template, other.template);
        self.params.append(&mut other.params);
        self
    }

    /// Logical disjunction (`(self) or (other)`).
    pub fn or(mut self, mut other: Self) -> Self {
        self.template = format!("({}) or ({})", self.template, other.template);
        self.params.append(&mut other.params);
        self
    }

    /// Logical negation (`not (self)`).
    pub fn not_expr(mut self) -> Self {
        self.template = format!("not ({})", self.template);
        self
    }

    pub fn eq_val<V: IntoSpydValue>(self, value: V) -> Result<Self, Error> {
        self.cmp_val("==", value)
    }

    pub fn ne_val<V: IntoSpydValue>(self, value: V) -> Result<Self, Error> {
        self.cmp_val("!=", value)
    }

    pub fn lt_val<V: IntoSpydValue>(self, value: V) -> Result<Self, Error> {
        self.cmp_val("<", value)
    }

    pub fn lte_val<V: IntoSpydValue>(self, value: V) -> Result<Self, Error> {
        self.cmp_val("<=", value)
    }

    pub fn gt_val<V: IntoSpydValue>(self, value: V) -> Result<Self, Error> {
        self.cmp_val(">", value)
    }

    pub fn gte_val<V: IntoSpydValue>(self, value: V) -> Result<Self, Error> {
        self.cmp_val(">=", value)
    }

    fn cmp_val<V: IntoSpydValue>(self, op: &str, value: V) -> Result<Self, Error> {
        let v = value.into_spyd_value()?;
        if matches!(v, Value::Null) {
            return match op {
                "==" => Ok(Self {
                    template: format!("({}) is null", self.template),
                    params: self.params,
                }),
                "!=" => Ok(Self {
                    template: format!("({}) is not null", self.template),
                    params: self.params,
                }),
                _ => Err(Error::Value("null only supports `==` and `!=`".to_owned())),
            };
        }
        let mut params = self.params;
        params.push(BoundParam::new(v));
        Ok(Self {
            template: format!("({}) {op} ?", self.template),
            params,
        })
    }

    pub fn asc(self) -> Order {
        Order::from_expr(self, false, None)
    }

    pub fn desc(self) -> Order {
        Order::from_expr(self, true, None)
    }
}

/// Shared operand representation passed to scalar functions and aggregates.
pub trait Operand {
    fn operand_sql(&self) -> Result<(String, Vec<BoundParam>), Error>;
}

impl Operand for Expr {
    fn operand_sql(&self) -> Result<(String, Vec<BoundParam>), Error> {
        Ok((format!("({})", self.template), self.params.clone()))
    }
}

/// Null placement in `sort ...`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullsOrder {
    First,
    Last,
}

impl NullsOrder {
    fn as_str(self) -> &'static str {
        match self {
            Self::First => "first",
            Self::Last => "last",
        }
    }
}

/// Sort clause (`column asc|desc [nulls first|last]`).
#[derive(Debug, Clone, PartialEq)]
pub struct Order {
    sql: String,
    params: Vec<BoundParam>,
    descending: bool,
    nulls: Option<NullsOrder>,
}

impl Order {
    pub fn from_column(
        name: &str,
        descending: bool,
        nulls: Option<NullsOrder>,
    ) -> Result<Self, Error> {
        Ok(Self {
            sql: quote_identifier(name)?,
            params: Vec::new(),
            descending,
            nulls,
        })
    }

    pub fn from_expr(expr: Expr, descending: bool, nulls: Option<NullsOrder>) -> Self {
        Self {
            sql: format!("({})", expr.template),
            params: expr.params,
            descending,
            nulls,
        }
    }

    pub(crate) fn clause(&self, binder: &mut Binder) -> Result<String, Error> {
        let mut out = binder.bind_template(&self.sql, &self.params)?;
        out.push_str(if self.descending { " desc" } else { " asc" });
        if let Some(nulls) = self.nulls {
            out.push_str(" nulls ");
            out.push_str(nulls.as_str());
        }
        Ok(out)
    }
}

/// Update assignment in `set { col: expr }`.
#[derive(Debug, Clone, PartialEq)]
pub struct Assignment {
    pub(crate) column: &'static str,
    pub(crate) template: String,
    pub(crate) params: Vec<BoundParam>,
}

/// Aggregate projection in `agg ...`.
#[derive(Debug, Clone, PartialEq)]
pub struct Aggregate {
    pub(crate) function: &'static str,
    pub(crate) sql: Option<String>,
    pub(crate) params: Vec<BoundParam>,
    pub(crate) distinct: bool,
    pub(crate) alias: Option<String>,
}

impl Aggregate {
    /// Rename the output column (`as alias`).
    pub fn as_alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = Some(alias.into());
        self
    }

    pub(crate) fn render(&self, binder: &mut Binder) -> Result<String, Error> {
        let inner = match &self.sql {
            Some(sql) => {
                let bound = binder.bind_template(sql, &self.params)?;
                if self.distinct {
                    format!("distinct {bound}")
                } else {
                    bound
                }
            }
            None => {
                if self.function == "count" {
                    "*".to_owned()
                } else {
                    String::new()
                }
            }
        };
        let mut text = format!("{}({inner})", self.function);
        if let Some(alias) = &self.alias {
            text.push_str(" as ");
            text.push_str(&quote_identifier(alias)?);
        }
        Ok(text)
    }
}

/// Type-safe column handle generated for every field by `spyd_model!`.
#[derive(Debug)]
pub struct Col<M, T> {
    pub name: &'static str,
    pub field_type: FieldType,
    _marker: PhantomData<fn() -> (M, T)>,
}

impl<M, T> Clone for Col<M, T> {
    fn clone(&self) -> Self {
        Self {
            name: self.name,
            field_type: self.field_type.clone(),
            _marker: PhantomData,
        }
    }
}

impl<M, T> Operand for Col<M, T> {
    fn operand_sql(&self) -> Result<(String, Vec<BoundParam>), Error> {
        Ok((quote_identifier(self.name)?, Vec::new()))
    }
}

impl<M, T> Col<M, T> {
    pub const fn new(name: &'static str, field_type: FieldType) -> Self {
        Self {
            name,
            field_type,
            _marker: PhantomData,
        }
    }

    /// Return this column as a bare `Expr` for combining with scalar functions.
    pub fn expr(self) -> Result<Expr, Error> {
        Ok(Expr {
            template: quote_identifier(self.name)?,
            params: Vec::new(),
        })
    }

    fn compare_param<V: CompatibleParam<T>>(self, op: &str, value: V) -> Result<Expr, Error> {
        let bound = value.into_bound_param(&self.field_type)?;
        let col = quote_identifier(self.name)?;
        if matches!(bound.value, Value::Null) {
            return match op {
                "==" => Ok(Expr {
                    template: format!("{col} is null"),
                    params: Vec::new(),
                }),
                "!=" => Ok(Expr {
                    template: format!("{col} is not null"),
                    params: Vec::new(),
                }),
                _ => Err(Error::Value("null only supports `==` and `!=`".to_owned())),
            };
        }
        Ok(Expr {
            template: format!("{col} {op} ?"),
            params: vec![bound],
        })
    }

    pub fn eq<V: CompatibleParam<T>>(self, value: V) -> Result<Expr, Error> {
        self.compare_param("==", value)
    }

    pub fn ne<V: CompatibleParam<T>>(self, value: V) -> Result<Expr, Error> {
        self.compare_param("!=", value)
    }

    pub fn lt<V: CompatibleParam<T>>(self, value: V) -> Result<Expr, Error> {
        self.compare_param("<", value)
    }

    pub fn lte<V: CompatibleParam<T>>(self, value: V) -> Result<Expr, Error> {
        self.compare_param("<=", value)
    }

    pub fn gt<V: CompatibleParam<T>>(self, value: V) -> Result<Expr, Error> {
        self.compare_param(">", value)
    }

    pub fn gte<V: CompatibleParam<T>>(self, value: V) -> Result<Expr, Error> {
        self.compare_param(">=", value)
    }

    pub fn col_eq<U>(self, other: Col<M, U>) -> Result<Expr, Error> {
        self.cmp_col("==", other)
    }

    pub fn col_ne<U>(self, other: Col<M, U>) -> Result<Expr, Error> {
        self.cmp_col("!=", other)
    }

    pub fn col_lt<U>(self, other: Col<M, U>) -> Result<Expr, Error> {
        self.cmp_col("<", other)
    }

    pub fn col_lte<U>(self, other: Col<M, U>) -> Result<Expr, Error> {
        self.cmp_col("<=", other)
    }

    pub fn col_gt<U>(self, other: Col<M, U>) -> Result<Expr, Error> {
        self.cmp_col(">", other)
    }

    pub fn col_gte<U>(self, other: Col<M, U>) -> Result<Expr, Error> {
        self.cmp_col(">=", other)
    }

    fn cmp_col<U>(self, op: &str, other: Col<M, U>) -> Result<Expr, Error> {
        Ok(Expr {
            template: format!(
                "{} {op} {}",
                quote_identifier(self.name)?,
                quote_identifier(other.name)?
            ),
            params: Vec::new(),
        })
    }

    pub fn like(self, pattern: &str) -> Result<Expr, Error> {
        let col = quote_identifier(self.name)?;
        let bound = BoundParam::new(pattern.into_spyd_value()?);
        Ok(Expr {
            template: format!("{col} like ?"),
            params: vec![bound],
        })
    }

    pub fn between<L: CompatibleParam<T>, H: CompatibleParam<T>>(
        self,
        low: L,
        high: H,
    ) -> Result<Expr, Error> {
        let col = quote_identifier(self.name)?;
        let low_b = low.into_bound_param(&self.field_type)?;
        let high_b = high.into_bound_param(&self.field_type)?;
        Ok(Expr {
            template: format!("{col} between ? and ?"),
            params: vec![low_b, high_b],
        })
    }

    pub fn in_list<V: CompatibleParam<T>>(
        self,
        values: impl IntoIterator<Item = V>,
    ) -> Result<Expr, Error> {
        let col = quote_identifier(self.name)?;
        let mut params = Vec::new();
        for item in values {
            params.push(item.into_bound_param(&self.field_type)?);
        }
        if params.is_empty() {
            return Ok(Expr {
                template: "false".to_owned(),
                params: Vec::new(),
            });
        }
        let placeholders = vec!["?"; params.len()].join(", ");
        Ok(Expr {
            template: format!("{col} in [{placeholders}]"),
            params,
        })
    }

    pub fn not_in<V: CompatibleParam<T>>(
        self,
        values: impl IntoIterator<Item = V>,
    ) -> Result<Expr, Error> {
        Ok(self.in_list(values)?.not_expr())
    }

    pub fn is_null(self) -> Result<Expr, Error> {
        Ok(Expr {
            template: format!("{} is null", quote_identifier(self.name)?),
            params: Vec::new(),
        })
    }

    pub fn is_not_null(self) -> Result<Expr, Error> {
        Ok(Expr {
            template: format!("{} is not null", quote_identifier(self.name)?),
            params: Vec::new(),
        })
    }

    pub fn asc(self) -> Result<Order, Error> {
        Order::from_column(self.name, false, None)
    }

    pub fn desc(self) -> Result<Order, Error> {
        Order::from_column(self.name, true, None)
    }

    pub fn asc_nulls(self, nulls: NullsOrder) -> Result<Order, Error> {
        Order::from_column(self.name, false, Some(nulls))
    }

    pub fn desc_nulls(self, nulls: NullsOrder) -> Result<Order, Error> {
        Order::from_column(self.name, true, Some(nulls))
    }

    pub fn set<V: CompatibleParam<T>>(self, value: V) -> Result<Assignment, Error> {
        let bound = value.into_bound_param(&self.field_type)?;
        Ok(Assignment {
            column: self.name,
            template: "?".to_owned(),
            params: vec![bound],
        })
    }

    pub fn set_expr(self, expr: Expr) -> Assignment {
        Assignment {
            column: self.name,
            template: format!("({})", expr.template),
            params: expr.params,
        }
    }
}

/// Argument accepted by scalar SpydQL function helpers.
pub enum Arg {
    Col(String),
    Expr(Expr),
    Val(BoundParam),
}

impl Arg {
    pub fn val<V: IntoSpydValue>(value: V) -> Result<Self, Error> {
        Ok(Self::Val(BoundParam::new(value.into_spyd_value()?)))
    }

    pub fn col<M, T>(col: Col<M, T>) -> Result<Self, Error> {
        Ok(Self::Col(quote_identifier(col.name)?))
    }

    fn render(self) -> (String, Vec<BoundParam>) {
        match self {
            Self::Col(c) => (c, Vec::new()),
            Self::Expr(e) => (format!("({})", e.template), e.params),
            Self::Val(v) => ("?".to_owned(), vec![v]),
        }
    }
}

impl<M, T> From<Col<M, T>> for Arg {
    fn from(col: Col<M, T>) -> Self {
        Self::Col(format!("`{}`", col.name.replace('`', "``")))
    }
}

impl From<Expr> for Arg {
    fn from(expr: Expr) -> Self {
        Self::Expr(expr)
    }
}

fn validated_fn_name(name: &str) -> Result<&str, Error> {
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err(Error::Value(format!("invalid SpydQL function `{name}`")));
    }
    Ok(name)
}

pub fn func(name: &str, args: Vec<Arg>) -> Result<Expr, Error> {
    let fn_name = validated_fn_name(name)?;
    let mut parts = Vec::with_capacity(args.len());
    let mut params = Vec::new();
    for arg in args {
        let (sql, mut p) = arg.render();
        parts.push(sql);
        params.append(&mut p);
    }
    Ok(Expr {
        template: format!("{fn_name}({})", parts.join(", ")),
        params,
    })
}

pub fn now() -> Expr {
    Expr {
        template: "now()".to_owned(),
        params: Vec::new(),
    }
}

pub fn lower(op: impl Operand) -> Result<Expr, Error> {
    let (sql, params) = op.operand_sql()?;
    Ok(Expr {
        template: format!("lower({sql})"),
        params,
    })
}

pub fn upper(op: impl Operand) -> Result<Expr, Error> {
    let (sql, params) = op.operand_sql()?;
    Ok(Expr {
        template: format!("upper({sql})"),
        params,
    })
}

pub fn length(op: impl Operand) -> Result<Expr, Error> {
    let (sql, params) = op.operand_sql()?;
    Ok(Expr {
        template: format!("length({sql})"),
        params,
    })
}

pub fn abs(op: impl Operand) -> Result<Expr, Error> {
    let (sql, params) = op.operand_sql()?;
    Ok(Expr {
        template: format!("abs({sql})"),
        params,
    })
}

pub fn round(op: impl Operand, digits: i64) -> Result<Expr, Error> {
    let (sql, mut params) = op.operand_sql()?;
    params.push(BoundParam::new(Value::I64(digits)));
    Ok(Expr {
        template: format!("round({sql}, ?)"),
        params,
    })
}

pub fn coalesce(args: Vec<Arg>) -> Result<Expr, Error> {
    func("coalesce", args)
}

pub fn concat(args: Vec<Arg>) -> Result<Expr, Error> {
    func("concat", args)
}

pub fn contains(haystack: impl Operand, needle: &str) -> Result<Expr, Error> {
    let (sql, mut params) = haystack.operand_sql()?;
    params.push(BoundParam::new(needle.into_spyd_value()?));
    Ok(Expr {
        template: format!("contains({sql}, ?)"),
        params,
    })
}

pub fn starts_with(haystack: impl Operand, prefix: &str) -> Result<Expr, Error> {
    let (sql, mut params) = haystack.operand_sql()?;
    params.push(BoundParam::new(prefix.into_spyd_value()?));
    Ok(Expr {
        template: format!("starts_with({sql}, ?)"),
        params,
    })
}

pub fn ends_with(haystack: impl Operand, suffix: &str) -> Result<Expr, Error> {
    let (sql, mut params) = haystack.operand_sql()?;
    params.push(BoundParam::new(suffix.into_spyd_value()?));
    Ok(Expr {
        template: format!("ends_with({sql}, ?)"),
        params,
    })
}

pub fn count() -> Aggregate {
    Aggregate {
        function: "count",
        sql: None,
        params: Vec::new(),
        distinct: false,
        alias: None,
    }
}

pub fn count_col(op: impl Operand) -> Result<Aggregate, Error> {
    let (sql, params) = op.operand_sql()?;
    Ok(Aggregate {
        function: "count",
        sql: Some(sql),
        params,
        distinct: false,
        alias: None,
    })
}

pub fn count_distinct(op: impl Operand) -> Result<Aggregate, Error> {
    let (sql, params) = op.operand_sql()?;
    Ok(Aggregate {
        function: "count",
        sql: Some(sql),
        params,
        distinct: true,
        alias: None,
    })
}

pub fn sum(op: impl Operand) -> Result<Aggregate, Error> {
    let (sql, params) = op.operand_sql()?;
    Ok(Aggregate {
        function: "sum",
        sql: Some(sql),
        params,
        distinct: false,
        alias: None,
    })
}

pub fn avg(op: impl Operand) -> Result<Aggregate, Error> {
    let (sql, params) = op.operand_sql()?;
    Ok(Aggregate {
        function: "avg",
        sql: Some(sql),
        params,
        distinct: false,
        alias: None,
    })
}

pub fn min(op: impl Operand) -> Result<Aggregate, Error> {
    let (sql, params) = op.operand_sql()?;
    Ok(Aggregate {
        function: "min",
        sql: Some(sql),
        params,
        distinct: false,
        alias: None,
    })
}

pub fn max(op: impl Operand) -> Result<Aggregate, Error> {
    let (sql, params) = op.operand_sql()?;
    Ok(Aggregate {
        function: "max",
        sql: Some(sql),
        params,
        distinct: false,
        alias: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Dummy;

    #[test]
    fn expr_renders_boolean_in_null_and_decimal_cast() {
        let email: Col<Dummy, String> = Col::new("email", FieldType::String { max_len: Some(120) });
        let price: Col<Dummy, Decimal> = Col::new(
            "price",
            FieldType::Decimal {
                precision: 12,
                scale: 2,
            },
        );
        let note: Col<Dummy, Option<String>> = Col::new("note", FieldType::Text);
        let id: Col<Dummy, u64> = Col::new("id", FieldType::U64);

        let pred = email
            .eq("ada@example.test")
            .unwrap()
            .and(price.gte("19.99").unwrap())
            .and(note.is_null().unwrap())
            .and(id.in_list([1u64, 2, 3]).unwrap());

        let mut binder = Binder::new();
        let sql = binder.bind_expr(&pred).unwrap();
        let params = binder.into_params();
        assert!(sql.contains("`email` == $1"));
        assert!(sql.contains("`price` >= cast($2 as decimal(12, 2))"));
        assert!(sql.contains("`note` is null"));
        assert!(sql.contains("`id` in [$3, $4, $5]"));
        assert_eq!(params.len(), 5);
    }

    #[test]
    fn empty_in_list_becomes_false_and_null_lt_fails() {
        let id: Col<Dummy, u64> = Col::new("id", FieldType::U64);
        let note: Col<Dummy, Option<String>> = Col::new("note", FieldType::Text);
        let mut b = Binder::new();
        let e = id.in_list(Vec::<u64>::new()).unwrap();
        assert_eq!(b.bind_expr(&e).unwrap(), "false");
        assert!(note.lt(Option::<String>::None).is_err());
    }
}
