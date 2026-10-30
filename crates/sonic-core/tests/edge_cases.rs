//! Exhaustive edge-case coverage for the core types.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};

use sonic_core::SonicError;
use sonic_core::types::datum::{DataType, Value};
use sonic_core::types::schema::{Field, Schema};
use sonic_core::util::{align_down, align_up, decode_varint, encode_varint};

fn hash_of<T: Hash>(value: &T) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

fn encode(value: &Value) -> Vec<u8> {
    let mut buffer = Vec::new();
    value.encode(&mut buffer);
    buffer
}

fn sample_values() -> Vec<Value> {
    vec![
        Value::Null,
        Value::Bool(true),
        Value::Bool(false),
        Value::I8(i8::MIN),
        Value::I8(i8::MAX),
        Value::I16(i16::MIN),
        Value::I16(i16::MAX),
        Value::I32(i32::MIN),
        Value::I32(i32::MAX),
        Value::I64(i64::MIN),
        Value::I64(i64::MAX),
        Value::U8(u8::MAX),
        Value::U16(u16::MAX),
        Value::U32(u32::MAX),
        Value::U64(u64::MAX),
        Value::F32(f32::MIN),
        Value::F32(f32::MAX),
        Value::F32(0.0),
        Value::F32(-0.0),
        Value::F64(f64::MIN),
        Value::F64(f64::MAX),
        Value::F64(0.0),
        Value::F64(-0.0),
        Value::String("hello".into()),
        Value::String(String::new().into()),
        Value::Text("hello".into()),
        Value::Bytes(vec![1, 2, 3].into()),
        Value::Bytes(Vec::new().into()),
        Value::Timestamp(i64::MIN),
        Value::Timestamp(i64::MAX),
        Value::Date(i32::MIN),
        Value::Date(i32::MAX),
        Value::Decimal {
            mantissa: 1_234_567_890_123_456_789,
            scale: 6,
        },
        Value::Decimal {
            mantissa: i128::MIN,
            scale: 0,
        },
        Value::Decimal {
            mantissa: 0,
            scale: 0,
        },
        Value::GeoPoint {
            lat: 90.0,
            lng: 180.0,
        },
        Value::GeoPoint {
            lat: -90.0,
            lng: -180.0,
        },
        Value::Json(serde_json::json!({"a": 1, "b": [true, null]})),
        Value::Json(serde_json::Value::Null),
        Value::Enum(0),
        Value::Enum(u16::MAX),
        Value::Vector(vec![1.0, 2.0, 3.0].into()),
        Value::Vector(Vec::new().into()),
    ]
}

#[test]
fn every_value_round_trips_through_the_binary_encoding() {
    for value in sample_values() {
        let encoded = encode(&value);
        let (decoded, consumed) = Value::decode(&encoded).unwrap();

        assert_eq!(decoded, value, "round trip failed for {value:?}");
        assert_eq!(consumed, encoded.len());
    }
}

#[test]
fn decoding_truncated_input_never_panics() {
    for value in sample_values() {
        let encoded = encode(&value);
        for length in 0..encoded.len() {
            let _ = Value::decode(&encoded[..length]);
        }
    }
}

#[test]
fn decoding_arbitrary_bytes_never_panics() {
    let mut state = 0x1234_5678_9ABC_DEF0u64;
    for _ in 0..20_000 {
        let mut buffer = Vec::new();
        for _ in 0..16 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            buffer.extend_from_slice(&state.to_le_bytes());
        }
        let _ = Value::decode(&buffer);
    }
}

#[test]
fn an_unknown_tag_is_rejected() {
    let mut encoded = encode(&Value::U64(1));
    encoded[0] = 0xFE;
    assert!(Value::decode(&encoded).is_err());
}

#[test]
fn a_truncated_length_prefix_is_rejected() {
    let mut encoded = encode(&Value::Bytes(vec![1, 2, 3, 4, 5].into()));
    encoded.truncate(3);
    assert!(Value::decode(&encoded).is_err());
}

#[test]
fn equal_decimals_hash_equally() {
    let first = Value::Decimal {
        mantissa: 10,
        scale: 1,
    };
    let second = Value::Decimal {
        mantissa: 100,
        scale: 2,
    };

    assert_eq!(first, second);
    assert_eq!(hash_of(&first), hash_of(&second));

    let mut map = HashMap::new();
    map.insert(first, 1);
    assert_eq!(map.get(&second), Some(&1));
}

#[test]
fn decimals_with_different_values_hash_differently() {
    let first = Value::Decimal {
        mantissa: 10,
        scale: 1,
    };
    let second = Value::Decimal {
        mantissa: 11,
        scale: 1,
    };

    assert_ne!(first, second);
    assert_ne!(hash_of(&first), hash_of(&second));
}

#[test]
fn a_negative_decimal_canonicalises_correctly() {
    let first = Value::Decimal {
        mantissa: -100,
        scale: 2,
    };
    let second = Value::Decimal {
        mantissa: -1,
        scale: 0,
    };

    assert_eq!(first, second);
    assert_eq!(hash_of(&first), hash_of(&second));
}

#[test]
fn a_string_and_a_text_with_the_same_content_are_not_equal() {
    let first = Value::String("same".into());
    let second = Value::Text("same".into());

    assert_ne!(first, second);
    assert_ne!(hash_of(&first), hash_of(&second));
}

#[test]
fn float_zeroes_with_different_signs_are_distinct() {
    assert_ne!(Value::F64(0.0), Value::F64(-0.0));
    assert_ne!(hash_of(&Value::F64(0.0)), hash_of(&Value::F64(-0.0)));
}

#[test]
fn not_a_number_equals_itself_so_that_it_can_be_hashed() {
    let value = Value::F64(f64::NAN);
    assert_eq!(value, value);
    assert_eq!(hash_of(&value), hash_of(&value));
}

#[test]
fn every_data_type_reports_its_true_fixed_width() {
    assert_eq!(DataType::Bool.fixed_size(), Some(1));
    assert_eq!(DataType::U8.fixed_size(), Some(1));
    assert_eq!(DataType::I8.fixed_size(), Some(1));
    assert_eq!(DataType::U16.fixed_size(), Some(2));
    assert_eq!(DataType::I16.fixed_size(), Some(2));
    assert_eq!(DataType::U32.fixed_size(), Some(4));
    assert_eq!(DataType::I32.fixed_size(), Some(4));
    assert_eq!(DataType::F32.fixed_size(), Some(4));
    assert_eq!(DataType::Date.fixed_size(), Some(4));
    assert_eq!(DataType::U64.fixed_size(), Some(8));
    assert_eq!(DataType::I64.fixed_size(), Some(8));
    assert_eq!(DataType::F64.fixed_size(), Some(8));
    assert_eq!(DataType::Timestamp.fixed_size(), Some(8));
    assert_eq!(DataType::GeoPoint.fixed_size(), Some(16));

    assert_eq!(DataType::String { max_len: None }.fixed_size(), None);
    assert_eq!(DataType::Text.fixed_size(), None);
    assert_eq!(DataType::Bytes.fixed_size(), None);
    assert_eq!(DataType::Json.fixed_size(), None);
    assert_eq!(DataType::GeoPolygon.fixed_size(), None);
    assert_eq!(DataType::Vector { dimensions: 1536 }.fixed_size(), None);
    assert_eq!(
        DataType::Enum {
            variants: vec!["a".into()]
        }
        .fixed_size(),
        None
    );
}

#[test]
fn a_schema_rejects_duplicate_field_names() {
    let error = Schema::new(vec![
        Field::new("id", DataType::U64),
        Field::new("id", DataType::I64),
    ])
    .unwrap_err();

    assert!(matches!(error, SonicError::Schema(_)));
}

#[test]
fn a_schema_rejects_more_than_one_primary_key() {
    let error = Schema::new(vec![
        Field::new("id", DataType::U64).primary_key(),
        Field::new("other", DataType::U64).primary_key(),
    ])
    .unwrap_err();

    assert!(matches!(error, SonicError::Schema(_)));
}

#[test]
fn a_deserialized_schema_still_resolves_its_fields() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::U64).primary_key(),
        Field::new("name", DataType::String { max_len: Some(64) }),
    ])
    .unwrap();

    let json = serde_json::to_string(&schema).unwrap();
    let restored: Schema = serde_json::from_str(&json).unwrap();

    assert_eq!(restored.field_by_name("id").unwrap().0, 0);
    assert_eq!(restored.field_by_name("name").unwrap().0, 1);
    assert!(restored.field_by_name("absent").is_none());
}

#[test]
fn two_schemas_with_the_same_fields_compare_equal() {
    let first = Schema::new(vec![Field::new("id", DataType::U64)]).unwrap();
    let second = Schema::new(vec![Field::new("id", DataType::U64)]).unwrap();

    assert_eq!(first, second);
}

#[test]
fn alignment_helpers_handle_every_boundary() {
    assert_eq!(align_up(0, 4096), Some(0));
    assert_eq!(align_up(1, 4096), Some(4096));
    assert_eq!(align_up(4096, 4096), Some(4096));
    assert_eq!(align_up(4097, 4096), Some(8192));
    assert_eq!(align_up(usize::MAX, 4096), None);
    assert_eq!(align_up(usize::MAX - 1, 4096), None);

    assert_eq!(align_down(0, 4096), 0);
    assert_eq!(align_down(4095, 4096), 0);
    assert_eq!(align_down(4096, 4096), 4096);
}

#[test]
fn varint_encodes_the_boundary_values_exactly() {
    let mut buffer = [0u8; 10];
    assert_eq!(encode_varint(0, &mut buffer).unwrap(), 1);
    assert_eq!(encode_varint(127, &mut buffer).unwrap(), 1);
    assert_eq!(encode_varint(128, &mut buffer).unwrap(), 2);
    assert_eq!(encode_varint(u64::MAX, &mut buffer).unwrap(), 10);
}

#[test]
fn varint_rejects_an_encoding_that_overflows_u64() {
    let overflowing = [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F];
    assert!(decode_varint(&overflowing).is_err());
}

#[test]
fn varint_rejects_an_unterminated_encoding() {
    assert!(decode_varint(&[0x80, 0x80, 0x80]).is_err());
    assert!(decode_varint(&[]).is_err());
}

#[test]
fn a_production_configuration_without_security_controls_is_rejected() {
    use sonic_core::config::{Environment, SonicConfig};

    let mut config = SonicConfig {
        environment: Environment::Production,
        ..SonicConfig::default()
    };
    assert!(config.validate().is_err());

    config.security.rls_enabled = true;
    config.security.audit_enabled = true;
    config.security.rbac_enabled = true;
    config.security.master_key_path = Some("/etc/sonic/master.key".into());
    config.network.tls_enabled = true;
    config.network.tls_cert_path = Some("/etc/sonic/cert.pem".into());
    config.network.tls_key_path = Some("/etc/sonic/key.pem".into());
    config.storage.sync_writes = true;
    config.wal.durability = sonic_core::config::WalDurability::Sync;

    assert!(config.validate().is_ok());
}

#[test]
fn a_configuration_that_claims_column_encryption_is_refused() {
    use sonic_core::config::SonicConfig;

    // Column encryption is not implemented, and an operator cannot tell from
    // the outside whether the data on the disk is encrypted. A configuration
    // that claims it is on is refused, so that the engine never stores
    // plaintext under a promise that it does not.
    let mut config = SonicConfig::default();
    config.security.column_encryption_enabled = true;

    let error = config
        .validate()
        .expect_err("a claim of encryption that nothing implements is accepted");
    assert!(
        error.to_string().contains("column encryption"),
        "the configuration was refused for the wrong reason: {error}"
    );

    // The default configuration does not claim it.
    assert!(!SonicConfig::default().security.column_encryption_enabled);
    assert!(SonicConfig::default().validate().is_ok());
}

#[test]
fn a_filesystem_that_is_full_is_named_as_such() {
    use sonic_core::error::{SonicError, StorageError};

    // A disk that is full is an operational condition, and the operator has to
    // be able to tell it apart from a read error: the store has to grow, and
    // nothing else about the failure says so.
    let full = std::io::Error::from(std::io::ErrorKind::StorageFull);
    let error = SonicError::from(full);
    match error {
        SonicError::Storage(StorageError::OutOfDiskSpace { .. }) => {}
        other => panic!("a full filesystem was not named: {other:?}"),
    }

    let quota = std::io::Error::from(std::io::ErrorKind::QuotaExceeded);
    assert!(matches!(
        SonicError::from(quota),
        SonicError::Storage(StorageError::OutOfDiskSpace { .. })
    ));

    // Every other I/O failure stays an I/O error.
    let other = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
    assert!(matches!(SonicError::from(other), SonicError::Io(_)));
}

#[test]
fn a_development_configuration_is_always_accepted() {
    use sonic_core::config::{Environment, SonicConfig};

    let config = SonicConfig {
        environment: Environment::Development,
        ..SonicConfig::default()
    };
    assert!(config.validate().is_ok());
}

// -------------------------------------------------------------------- redaction

#[test]
fn the_debug_output_of_a_value_never_contains_the_payload() {
    let secrets = [
        Value::String("alice@example.com".into()),
        Value::Text("the quick brown fox".into()),
        Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef].into()),
        Value::Json(serde_json::json!({"ssn": "123-45-6789"})),
    ];

    for value in &secrets {
        let rendered = format!("{value:?}");
        for fragment in [
            "alice@example.com",
            "the quick brown fox",
            "123-45-6789",
            "deadbeef",
        ] {
            assert!(
                !rendered.contains(fragment),
                "the debug output {rendered} leaked {fragment}"
            );
        }
        assert!(
            rendered.contains("redacted"),
            "the debug output {rendered} does not report that it was redacted"
        );
    }
}

#[test]
fn the_debug_output_of_a_value_still_describes_its_type() {
    assert_eq!(format!("{:?}", Value::Null), "Null");
    assert_eq!(format!("{:?}", Value::U64(42)), "U64(42)");
    assert!(
        format!("{:?}", Value::String("abc".into())).starts_with("String("),
        "the debug output does not name the variant"
    );
}

#[test]
fn a_vector_that_holds_a_nan_is_equal_to_itself() {
    let vector = Value::Vector(vec![1.0, f32::NAN, 3.0].into());
    assert_eq!(vector, vector.clone());
}

#[test]
fn equal_vectors_hash_alike_and_signed_zeros_are_told_apart() {
    let positive = Value::Vector(vec![0.0].into());
    let negative = Value::Vector(vec![-0.0].into());

    // The scalar floats tell the two zeros apart, and the vectors agree with
    // them, because equal values have to hash alike and the hash sees the
    // bits.
    assert_ne!(Value::F32(0.0), Value::F32(-0.0));
    assert_ne!(positive, negative);
    assert_eq!(hash_of(&positive), hash_of(&positive.clone()));
}
