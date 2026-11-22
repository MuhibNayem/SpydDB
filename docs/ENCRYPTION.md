# Encryption

SonicDB has two independent encryption layers:

- **Storage encryption** protects pages, WAL payloads, and the double-write
  staging area at rest. See [STORAGE_ENCRYPTION.md](./STORAGE_ENCRYPTION.md).
- **Column encryption** protects individual field values inside a row, with a
  separate keyring and blind indexes.

## Backups and keys

A format-2 backup manifest records whether storage encryption and column
encryption were active, and `backup.sha256` covers the relative path, length,
and bytes of every backup file. Verification and restore refuse an encrypted
backup when the matching storage key or column keyring is not configured.
The key files are intentionally not copied into the backup; keep them in a
separate, access-controlled key store and retain old keys for the backup
retention window.

## Column encryption

### Implemented foundation

`sonic-query::Keyring` provides the storage-independent cryptographic layer:

- AES-256-GCM-SIV keyed envelopes;
- key identifiers and a durable private keyring file;
- 96-bit random nonces per value;
- the key identifier and caller-associated data are authenticated; the
  collection, field, and physical tenant are bound, so an envelope cannot be
  moved to another key, field, or tenant by editing its header;
- rotation: old keys remain available for decryption while new values use the
  active key;
- tamper, missing-key, and wrong-AAD rejection;
- zeroization of key material on drop;
- minimum key-length and malformed-key-file checks.

`FieldSchema` now carries `encrypted`, and `RowCodec` writes those fields with
an authenticated encrypted tag. The ciphertext is part of the row value, so
the WAL, memtable, checkpoint, backup, PITR, and read path all carry it without
a separate plaintext copy. The collection and field identifiers are bound as
associated data. Encrypted fields are refused as primary or ordinary index
keys, and encryption is enabled only when a keyring path is configured.

## Blind indexes

A `blind` index stores an HMAC-SHA-256 token over the encoded field value
instead of the value itself:

```sql
create collection people { id: u64 primary, ssn: string(20) encrypted }
create index by_ssn on people (ssn) using blind
```

The token key is a dedicated 256-bit blind-index key stored beside the
encryption keys. It is deliberately independent of the encryption-key
rotation: rotating encryption does not invalidate existing blind entries.
The collection identifier and field identifier are bound into the HMAC, so a
token cannot be replayed across a field or collection. The planner uses a
blind index only when every indexed field is constrained by equality. Range,
order, prefix, window-ordering, and sort predicates over an encrypted field are
refused before execution; they never fall back to a decrypted scan. Encrypted
fields cannot have an ordered, hash, primary-key, or unique index without the
blind kind.

An encrypted field that is unique **must** use `unique ... using blind`; the
uniqueness check compares the keyed token, not the ciphertext, so equal
plaintext collides while different plaintext does not.

## Masking

A policy mask is compiled as a field-typed expression, evaluated after the
row-security predicate and before the user predicate and projection. A user
therefore cannot use a masked field to probe the hidden value:

```sql
policy email_mask on people { mask email: "<redacted>" }
```

Masks are read-path projections only. The write path strips every mask before
it plans an update or delete, so a mask can never be written back as data.
Masks can target roles with `for role("viewer", "analyst")`; a session applies
the mask when it holds any named role. A mask without a target applies to every
non-system session. The target list is stored in the catalog and survives
reopen, PITR, and catalog images.

## Rotation

`Database::rotate_keyring` persists a new active key before rewriting any
value, keeps every old key for decryption, and re-encrypts ordinary row values
and columnar segments in bounded, atomic batches. A crash during the pass
leaves a readable mix of old and new envelopes; running the method again
resumes the rewrite. Blind-index tokens use a separate key and do not need a
rebuild. `Database::retire_old_keys` removes all non-active keys only after a
full decryptability scan proves that no stored row or segment needs them; the
keyring file and live ring change only after that proof succeeds. Backups
retained outside the store may still require the old key, so retirement is an
operator action after the backup-retention window closes.

## Still required

1. Complete join/aggregate/spill-path coverage for masked values.
2. Join, aggregate, and spill-path tests for encrypted and masked values.

See [KEY_MANAGEMENT.md](./KEY_MANAGEMENT.md) for external key providers,
rotation, retirement, backup retention, and lost-key recovery.

## Non-claims

Blind indexes reveal equality collisions by design. They do not support
range, order, prefix, or aggregation over the hidden value, and a compromised
blind key allows an offline dictionary attack on low-entropy domains. The
masking implementation is global to a collection; it is not yet selected per
role or per session attribute.
