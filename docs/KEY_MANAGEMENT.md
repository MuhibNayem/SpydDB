# Key management

SonicDB has two independent key layers:

- **Storage key**: one 256-bit key encrypts pages and WAL records.
- **Column keyring**: a JSON keyring with an active key, retained old keys, and
  a blind-index key.

Neither key is stored in the data directory. Keep both in an external secret
store and give the server only the material it needs at startup.

## External key providers

A path may be an environment reference instead of a filesystem path:

```json
{
  "storage": {
    "encryption_key_path": "env:SONICDB_STORAGE_KEY"
  },
  "security": {
    "column_encryption_enabled": true,
    "master_key_path": "env:SONICDB_COLUMN_KEYRING"
  }
}
```

`SONICDB_STORAGE_KEY` is either 32 raw bytes or 64 hexadecimal characters.
`SONICDB_COLUMN_KEYRING` is the JSON keyring document itself. A secrets
manager or KMS sidecar can inject these variables at process start, so the key
material is never written into the SonicDB data tree.

`env:` keys are read-only for rotation: persist a new key in the external
provider and restart with it. File-backed keys can use the rotation commands
below.

## Rotation

For file-backed storage keys:

1. Write the new storage key to a private file.
2. Start the server with the new active key and the old key in
   `storage.encryption_old_key_paths`.
3. Run `sonic-cli --embedded --data DIR --storage-key NEW
   --old-storage-key OLD --rotate-storage --retire-storage-keys`.
4. Keep the old key until every retained backup expires.

For the column keyring:

```sh
sonic-cli --embedded --data DIR --keyring KEYRING --rotate-keyring
sonic-cli --embedded --data DIR --keyring KEYRING --retire-old-keys
```

Rotation writes the new active key before rewriting values. Retirement scans
every stored row and columnar segment and removes old keys only after proving
that none still needs them.

## Backups and recovery

A backup records which encryption layers were active. Verification and restore
refuse an encrypted backup without the matching storage key or column keyring.
Keep keys outside the backup image and retain the old key for at least the
backup retention window.

If a key is lost, the affected ciphertext is unrecoverable. Restore the newest
verified backup whose key is still available, and rotate every credential that
may have shared the lost key. Do not open a store with a substituted key: the
engine authenticates ciphertext and fails closed rather than returning
unauthenticated plaintext.

## CMEK

The external key reference is the CMEK boundary: the KMS owns the key, and the
server receives only a short-lived value through its secret-injection path.
Direct cloud-provider KMS API calls are not built into this build; use a KMS
agent or sidecar that injects `env:` values before starting the server.
