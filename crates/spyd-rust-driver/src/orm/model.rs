//! `Model` trait, type inference helpers, and declarative `spyd_model!` macro.

use spyd_core::types::datum::Value;

use crate::Error;

use super::schema::{FieldType, ModelSchema};
use super::value::{
    Date, Decimal, EnumOrdinal, GeoPoint, IntoSpydValue, Timestamp, UuidBytes, Vector,
};

/// Implemented by collections declared with [`spyd_model!`].
pub trait Model: Sized {
    /// Rust type of the primary key (unwrapped from `Option<T>` when nullable/auto-increment).
    type PrimaryKey: IntoSpydValue + Clone;

    /// Collection and column schema definition.
    fn schema() -> ModelSchema;

    /// Primary key value for this record (`None` before an auto-increment insert).
    fn primary_key(&self) -> Option<Self::PrimaryKey>;

    /// Primary key `(column, value)` pairs used in `where` clauses.
    fn primary_key_pairs(&self) -> Result<Vec<(&'static str, Value)>, Error>;

    /// `(column, value)` pairs for `insert` (auto-increment `None` keys are omitted).
    fn to_insert_pairs(&self) -> Result<Vec<(&'static str, Value)>, Error>;

    /// Non-primary `(column, value)` pairs for `set { ... }` updates.
    fn to_update_pairs(&self) -> Result<Vec<(&'static str, Value)>, Error>;

    /// Construct `Self` from a SpydWire row ordered to match `Self::schema().fields`.
    fn from_row(row: &[Value]) -> Result<Self, Error>;
}

/// Resolves default [`FieldType`] and nullability from a Rust field type without macro token matching.
pub trait FieldMeta {
    fn infer_field_type() -> FieldType;
    fn is_nullable_rust_type() -> bool {
        false
    }
}

/// Extracts `Option<PrimaryKey>` cleanly whether a `#[primary]` field is `T` or `Option<T>`.
pub trait PrimaryKeyField {
    type Key: IntoSpydValue + Clone;
    fn as_pk_option(&self) -> Option<Self::Key>;
}

impl<T: FieldMeta> FieldMeta for Option<T> {
    fn infer_field_type() -> FieldType {
        T::infer_field_type()
    }

    fn is_nullable_rust_type() -> bool {
        true
    }
}

impl<T: IntoSpydValue + Clone> PrimaryKeyField for Option<T> {
    type Key = T;

    fn as_pk_option(&self) -> Option<Self::Key> {
        self.clone()
    }
}

macro_rules! impl_field_meta {
    ($($ty:ty => $ft:expr),* $(,)?) => {
        $(
            impl FieldMeta for $ty {
                fn infer_field_type() -> FieldType {
                    $ft
                }
            }

            impl PrimaryKeyField for $ty {
                type Key = $ty;

                fn as_pk_option(&self) -> Option<Self::Key> {
                    Some(self.clone())
                }
            }
        )*
    };
}

impl_field_meta!(
    bool => FieldType::Bool,
    u8 => FieldType::U8,
    u16 => FieldType::U16,
    u32 => FieldType::U32,
    u64 => FieldType::U64,
    i8 => FieldType::I8,
    i16 => FieldType::I16,
    i32 => FieldType::I32,
    i64 => FieldType::I64,
    f32 => FieldType::F32,
    f64 => FieldType::F64,
    String => FieldType::Text,
    Vec<u8> => FieldType::Bytes,
    Timestamp => FieldType::Timestamp,
    Date => FieldType::Date,
    GeoPoint => FieldType::GeoPoint,
    UuidBytes => FieldType::Uuid,
    serde_json::Value => FieldType::Json,
    EnumOrdinal => FieldType::U16,
);

impl FieldMeta for Decimal {
    fn infer_field_type() -> FieldType {
        FieldType::Decimal {
            precision: 38,
            scale: 18,
        }
    }
}

impl PrimaryKeyField for Decimal {
    type Key = Decimal;

    fn as_pk_option(&self) -> Option<Self::Key> {
        Some(*self)
    }
}

impl FieldMeta for Vector {
    fn infer_field_type() -> FieldType {
        FieldType::Vector { dimensions: 1 }
    }
}

/// Declare a SpydDB collection model with compile-time typed columns and schema metadata.
#[macro_export]
macro_rules! spyd_model {
    (
        #[collection = $collection:literal]
        #[columnar]
        $(#[index(name = $idx_name:literal, fields = [$($idx_f:literal),+ $(,)?] $(, kind = $idx_kind:ident)? )])*
        $(#[unique_index(name = $uidx_name:literal, fields = [$($uidx_f:literal),+ $(,)?] $(, kind = $uidx_kind:ident)? )])*
        $vis:vis struct $Model:ident {
            $(
                $(#[$($attr:tt)*])*
                $fvis:vis $field:ident : $fty:ty
            ),* $(,)?
        }
    ) => {
        $crate::spyd_model!(@emit
            collection = $collection,
            columnar = true,
            indexes = [ $( ($idx_name, [$($idx_f),+], false, $crate::spyd_model!(@opt_kind $($idx_kind)?)) ),*
                        $( ($uidx_name, [$($uidx_f),+], true, $crate::spyd_model!(@opt_kind $($uidx_kind)?)) ),* ],
            vis = $vis,
            model = $Model,
            fields = [ $( { attrs [ $(#[$($attr)*])* ], fvis $fvis, field $field, fty $fty } ),* ]
        );
    };

    (
        #[collection = $collection:literal]
        $(#[index(name = $idx_name:literal, fields = [$($idx_f:literal),+ $(,)?] $(, kind = $idx_kind:ident)? )])*
        $(#[unique_index(name = $uidx_name:literal, fields = [$($uidx_f:literal),+ $(,)?] $(, kind = $uidx_kind:ident)? )])*
        $vis:vis struct $Model:ident {
            $(
                $(#[$($attr:tt)*])*
                $fvis:vis $field:ident : $fty:ty
            ),* $(,)?
        }
    ) => {
        $crate::spyd_model!(@emit
            collection = $collection,
            columnar = false,
            indexes = [ $( ($idx_name, [$($idx_f),+], false, $crate::spyd_model!(@opt_kind $($idx_kind)?)) ),*
                        $( ($uidx_name, [$($uidx_f),+], true, $crate::spyd_model!(@opt_kind $($uidx_kind)?)) ),* ],
            vis = $vis,
            model = $Model,
            fields = [ $( { attrs [ $(#[$($attr)*])* ], fvis $fvis, field $field, fty $fty } ),* ]
        );
    };

    (@opt_kind) => { None };
    (@opt_kind btree) => { Some($crate::orm::IndexKind::BTree) };
    (@opt_kind hash) => { Some($crate::orm::IndexKind::Hash) };
    (@opt_kind blind) => { Some($crate::orm::IndexKind::Blind) };

    (@emit
        collection = $collection:literal,
        columnar = $model_columnar:expr,
        indexes = [ $( ($idx_name:literal, [$($idx_f:literal),+], $idx_uniq:literal, $idx_kind:expr) ),* ],
        vis = $vis:vis,
        model = $Model:ident,
        fields = [ $( { attrs [ $(#[$($attr:tt)*])* ], fvis $fvis:vis, field $field:ident, fty $fty:ty } ),* ]
    ) => {
        #[derive(Debug, Clone, PartialEq)]
        $vis struct $Model {
            $(
                $fvis $field : $fty,
            )*
        }

        impl $Model {
            $(
                #[allow(dead_code)]
                pub fn $field() -> $crate::orm::Col<Self, $fty> {
                    $crate::orm::Col::new(
                        stringify!($field),
                        $crate::spyd_model!(@resolve_field_type ($fty) $(#[$($attr)*])*),
                    )
                }
            )*
        }

        impl $crate::orm::Model for $Model {
            type PrimaryKey = $crate::spyd_model!(@find_pk_type
                fields [ $( ($fty : $(#[$($attr)*])*) ),* ]
            );

            fn schema() -> $crate::orm::ModelSchema {
                let mut fields = Vec::new();
                let model_columnar: bool = $model_columnar;
                $(
                    let mut def = $crate::orm::FieldDef::new(
                        stringify!($field),
                        $crate::spyd_model!(@resolve_field_type ($fty) $(#[$($attr)*])*),
                    );
                    if model_columnar {
                        def = def.store_column();
                    }
                    if !<$fty as $crate::orm::model::FieldMeta>::is_nullable_rust_type() {
                        def = def.nullable(false);
                    }
                    $(
                        $crate::spyd_model!(@apply_field_attr def; #[$($attr)*]);
                    )*
                    fields.push(def);
                )*
                let indexes = vec![
                    $(
                        $crate::orm::IndexDef::new(
                            $idx_name,
                            vec![$($idx_f),+],
                            $idx_uniq,
                            $idx_kind,
                        )
                    ),*
                ];
                $crate::orm::ModelSchema {
                    model_name: stringify!($Model),
                    collection: $collection,
                    fields,
                    indexes,
                }
            }

            fn primary_key(&self) -> Option<Self::PrimaryKey> {
                $crate::spyd_model!(@extract_pk self
                    fields [ $( ($field : $fty : $(#[$($attr)*])*) ),* ]
                )
            }

            fn primary_key_pairs(&self) -> Result<Vec<(&'static str, $crate::orm::Value)>, $crate::Error> {
                let mut pairs = Vec::new();
                let schema = <Self as $crate::orm::Model>::schema();
                $(
                    let is_pk = schema.field(stringify!($field)).is_some_and(|f| f.primary);
                    if is_pk {
                        let v = $crate::orm::IntoSpydValue::into_spyd_value(self.$field.clone())?;
                        if matches!(v, $crate::orm::Value::Null) {
                            return Err($crate::Error::Value(format!(
                                "primary key field `{}` is null",
                                stringify!($field)
                            )));
                        }
                        pairs.push((stringify!($field), v));
                    }
                )*
                if pairs.is_empty() {
                    return Err($crate::Error::Schema(format!(
                        "`{}` does not have a #[primary] field",
                        stringify!($Model)
                    )));
                }
                Ok(pairs)
            }

            fn to_insert_pairs(&self) -> Result<Vec<(&'static str, $crate::orm::Value)>, $crate::Error> {
                let mut pairs = Vec::new();
                let schema = <Self as $crate::orm::Model>::schema();
                $(
                    let fdef = schema.field(stringify!($field));
                    let is_auto = fdef.is_some_and(|f| f.auto_increment);
                    let has_default = fdef.is_some_and(|f| f.default.is_some());
                    let v = $crate::orm::IntoSpydValue::into_spyd_value(self.$field.clone())?;
                    if !(matches!(v, $crate::orm::Value::Null) && (is_auto || has_default)) {
                        pairs.push((stringify!($field), v));
                    }
                )*
                Ok(pairs)
            }

            fn to_update_pairs(&self) -> Result<Vec<(&'static str, $crate::orm::Value)>, $crate::Error> {
                let mut pairs = Vec::new();
                let schema = <Self as $crate::orm::Model>::schema();
                $(
                    let is_pk = schema.field(stringify!($field)).is_some_and(|f| f.primary);
                    if !is_pk {
                        let v = $crate::orm::IntoSpydValue::into_spyd_value(self.$field.clone())?;
                        pairs.push((stringify!($field), v));
                    }
                )*
                Ok(pairs)
            }

            fn from_row(row: &[$crate::orm::Value]) -> Result<Self, $crate::Error> {
                let schema = <Self as $crate::orm::Model>::schema();
                if row.len() != schema.fields.len() {
                    return Err($crate::Error::Value(format!(
                        "`{}` expects {} columns, got {}",
                        stringify!($Model),
                        schema.fields.len(),
                        row.len()
                    )));
                }
                let mut iter = row.iter();
                Ok(Self {
                    $(
                        $field: {
                            let cell = iter.next().ok_or_else(|| {
                                $crate::Error::Value("unexpected end of row".to_owned())
                            })?;
                            <$fty as $crate::orm::FromSpydValue>::from_spyd_value(cell)?
                        },
                    )*
                })
            }
        }
    };

    (@apply_field_attr $def:ident; #[primary]) => { $def = $def.primary(); };
    (@apply_field_attr $def:ident; #[auto_increment]) => { $def = $def.auto_increment(); };
    (@apply_field_attr $def:ident; #[not_null]) => { $def = $def.not_null(); };
    (@apply_field_attr $def:ident; #[nullable]) => { $def = $def.nullable(true); };
    (@apply_field_attr $def:ident; #[unique]) => { $def = $def.unique(); };
    (@apply_field_attr $def:ident; #[encrypted]) => { $def = $def.encrypted(); };
    (@apply_field_attr $def:ident; #[store_column]) => { $def = $def.store_column(); };
    (@apply_field_attr $def:ident; #[index(btree)]) => { $def = $def.index($crate::orm::IndexKind::BTree); };
    (@apply_field_attr $def:ident; #[index(hash)]) => { $def = $def.index($crate::orm::IndexKind::Hash); };
    (@apply_field_attr $def:ident; #[index(blind)]) => { $def = $def.index($crate::orm::IndexKind::Blind); };
    (@apply_field_attr $def:ident; #[default = Now]) => { $def = $def.default($crate::orm::DefaultValue::Now); };
    (@apply_field_attr $def:ident; #[default = Null]) => { $def = $def.default($crate::orm::DefaultValue::Null); };
    (@apply_field_attr $def:ident; #[default = Bool($v:literal)]) => { $def = $def.default($crate::orm::DefaultValue::Bool($v)); };
    (@apply_field_attr $def:ident; #[default = I64($v:literal)]) => { $def = $def.default($crate::orm::DefaultValue::I64($v)); };
    (@apply_field_attr $def:ident; #[default = U64($v:literal)]) => { $def = $def.default($crate::orm::DefaultValue::U64($v)); };
    (@apply_field_attr $def:ident; #[default = F64($v:literal)]) => { $def = $def.default($crate::orm::DefaultValue::F64($v)); };
    (@apply_field_attr $def:ident; #[default = Str($v:literal)]) => { $def = $def.default($crate::orm::DefaultValue::Str($v)); };
    (@apply_field_attr $def:ident; #[default = Decimal($v:literal)]) => { $def = $def.default($crate::orm::DefaultValue::Decimal($v)); };
    (@apply_field_attr $def:ident; #[spyd_type = $($st:tt)*]) => {};

    (@resolve_field_type ($fty:ty)) => {
        <$fty as $crate::orm::model::FieldMeta>::infer_field_type()
    };
    (@resolve_field_type ($fty:ty) #[spyd_type = $($st:tt)*] $($rest:tt)*) => {
        $crate::spyd_model!(@parse_spyd_ty $($st)*)
    };
    (@resolve_field_type ($fty:ty) #[$($other:tt)*] $($rest:tt)*) => {
        $crate::spyd_model!(@resolve_field_type ($fty) $($rest)*)
    };

    (@parse_spyd_ty Bool) => { $crate::orm::FieldType::Bool };
    (@parse_spyd_ty U8) => { $crate::orm::FieldType::U8 };
    (@parse_spyd_ty U16) => { $crate::orm::FieldType::U16 };
    (@parse_spyd_ty U32) => { $crate::orm::FieldType::U32 };
    (@parse_spyd_ty U64) => { $crate::orm::FieldType::U64 };
    (@parse_spyd_ty I8) => { $crate::orm::FieldType::I8 };
    (@parse_spyd_ty I16) => { $crate::orm::FieldType::I16 };
    (@parse_spyd_ty I32) => { $crate::orm::FieldType::I32 };
    (@parse_spyd_ty I64) => { $crate::orm::FieldType::I64 };
    (@parse_spyd_ty F32) => { $crate::orm::FieldType::F32 };
    (@parse_spyd_ty F64) => { $crate::orm::FieldType::F64 };
    (@parse_spyd_ty Decimal($p:literal, $s:literal)) => {
        $crate::orm::FieldType::Decimal { precision: $p, scale: $s }
    };
    (@parse_spyd_ty String($len:literal)) => {
        $crate::orm::FieldType::String { max_len: Some($len) }
    };
    (@parse_spyd_ty String) => {
        $crate::orm::FieldType::String { max_len: None }
    };
    (@parse_spyd_ty Text) => { $crate::orm::FieldType::Text };
    (@parse_spyd_ty Bytes) => { $crate::orm::FieldType::Bytes };
    (@parse_spyd_ty Timestamp) => { $crate::orm::FieldType::Timestamp };
    (@parse_spyd_ty Date) => { $crate::orm::FieldType::Date };
    (@parse_spyd_ty Uuid) => { $crate::orm::FieldType::Uuid };
    (@parse_spyd_ty Json) => { $crate::orm::FieldType::Json };
    (@parse_spyd_ty Vector($dim:literal)) => { $crate::orm::FieldType::Vector { dimensions: $dim } };
    (@parse_spyd_ty GeoPoint) => { $crate::orm::FieldType::GeoPoint };
    (@parse_spyd_ty Enum($($v:literal),+ $(,)?)) => {
        $crate::orm::FieldType::Enum(vec![$($v),+])
    };

    (@find_pk_type fields []) => { $crate::orm::Value };
    (@find_pk_type fields [ ($fty:ty : $(#[$($attr:tt)*])*) $(, $rest:tt)* ]) => {
        $crate::spyd_model!(@check_field_pk ($fty) [ $(#[$($attr)*])* ] rest [ $($rest),* ])
    };
    (@check_field_pk ($fty:ty) [] rest [ $($rest:tt)* ]) => {
        $crate::spyd_model!(@find_pk_type fields [ $($rest),* ])
    };
    (@check_field_pk ($fty:ty) [ #[primary] $($more:tt)* ] rest [ $($rest:tt)* ]) => {
        <$fty as $crate::orm::model::PrimaryKeyField>::Key
    };
    (@check_field_pk ($fty:ty) [ #[auto_increment] $($more:tt)* ] rest [ $($rest:tt)* ]) => {
        <$fty as $crate::orm::model::PrimaryKeyField>::Key
    };
    (@check_field_pk ($fty:ty) [ #[$($other:tt)*] $($more:tt)* ] rest [ $($rest:tt)* ]) => {
        $crate::spyd_model!(@check_field_pk ($fty) [ $($more)* ] rest [ $($rest)* ])
    };

    (@extract_pk $self:ident fields []) => { None };
    (@extract_pk $self:ident fields [ ($field:ident : $fty:ty : $(#[$($attr:tt)*])*) $(, $rest:tt)* ]) => {
        $crate::spyd_model!(@extract_field_pk $self $field ($fty) [ $(#[$($attr)*])* ] rest [ $($rest),* ])
    };
    (@extract_field_pk $self:ident $field:ident ($fty:ty) [] rest [ $($rest:tt)* ]) => {
        $crate::spyd_model!(@extract_pk $self fields [ $($rest),* ])
    };
    (@extract_field_pk $self:ident $field:ident ($fty:ty) [ #[primary] $($more:tt)* ] rest [ $($rest:tt)* ]) => {
        <$fty as $crate::orm::model::PrimaryKeyField>::as_pk_option(&$self.$field)
    };
    (@extract_field_pk $self:ident $field:ident ($fty:ty) [ #[auto_increment] $($more:tt)* ] rest [ $($rest:tt)* ]) => {
        <$fty as $crate::orm::model::PrimaryKeyField>::as_pk_option(&$self.$field)
    };
    (@extract_field_pk $self:ident $field:ident ($fty:ty) [ #[$($other:tt)*] $($more:tt)* ] rest [ $($rest:tt)* ]) => {
        $crate::spyd_model!(@extract_field_pk $self $field ($fty) [ $($more)* ] rest [ $($rest)* ])
    };
}

#[cfg(test)]
mod tests {
    use super::super::value::{Decimal, Timestamp};
    use super::*;

    spyd_model! {
        #[collection = "test_users"]
        #[index(name = "idx_users_name_active", fields = ["name", "active"])]
        pub struct TestUser {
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
            #[default = Now]
            pub joined: Option<Timestamp>,
        }
    }

    #[test]
    fn spyd_model_generates_schema_columns_and_roundtrip() {
        let schema = TestUser::schema();
        assert_eq!(schema.collection, "test_users");
        assert_eq!(schema.primary_keys(), vec!["id"]);
        assert_eq!(
            schema.fields[1].ddl(true).unwrap(),
            "`email`: string(160) not_null unique"
        );
        assert_eq!(TestUser::email().name, "email");

        let user = TestUser {
            id: None,
            email: "ada@example.test".to_owned(),
            name: "Ada".to_owned(),
            balance: "12.50".parse().unwrap(),
            active: true,
            joined: None,
        };
        assert_eq!(user.primary_key(), None);
        let insert = user.to_insert_pairs().unwrap();
        assert_eq!(insert.len(), 4);

        let decoded = TestUser::from_row(&[
            Value::U64(7),
            super::super::value::spyd_str("ada@example.test"),
            super::super::value::spyd_str("Ada"),
            Value::Decimal {
                mantissa: 1250,
                scale: 2,
            },
            Value::Bool(true),
            Value::Timestamp(1_700_000_000_000_000),
        ])
        .unwrap();
        assert_eq!(decoded.id, Some(7));
        assert_eq!(decoded.primary_key(), Some(7));
        assert_eq!(decoded.balance.to_string(), "12.50");
    }
}
