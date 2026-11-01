# Storage encryption at rest

## What is encrypted

When `storage.encryption_key_path` is set, the storage engine encrypts:

- page tuple and slot regions,
- write-ahead log payloads,
- double-write staging pages.

The page header, WAL frame header, and staging footer remain in the clear.
They carry the page identifier, page type, LSN, record type, frame length, and
checksums. They never carry a key, value, schema definition, or catalog body.
The metadata page is encrypted like every other page.

The cipher is AES-256-GCM-SIV. Page encryption binds the page header as
associated data and stores a fresh 96-bit nonce in the page trailer. WAL
payload encryption binds the LSN and record type. A wrong key, a modified
header, or a modified ciphertext is reported as corruption; the engine never
returns unauthenticated plaintext.

## Key file

The key is a raw 32-byte file. It is not generated in or stored under the data
directory. Create it with owner-only permissions:

```sh
umask 077
head -c 32 /dev/urandom > /etc/sonicdb/storage.key
chmod 600 /etc/sonicdb/storage.key
```

Configure it in `sonicdb.toml`:

```toml
[storage]
encryption_key_path = "/etc/sonicdb/storage.key"
```

A key file that is readable by group or world is refused on Unix. A store
that contains encrypted pages refuses to open when the key is missing. A
store opened with a different key fails authentication before returning a
page or replaying a record.

## Page format v2

Encryption needs a nonce and an authentication tag, and a page is a fixed
16 KiB. Page format v2 reserves the final 32 bytes:

```text
[ header 64 B ][ tuples and slots ][ nonce 12 B ][ tag 16 B ][ reserved 4 B ]
```

The usable tuple/slot region is therefore 16,288 bytes. Every page written by
this build is format v2. The build does not read page format v1: a v1 store
must be exported and reloaded with a v1-capable build before upgrading.

Enabling a storage key on an existing unencrypted v2 store does not
retroactively encrypt old pages or old WAL records. The operator rotation path
rewrites pages and discards old WAL only after a full checkpoint and clean
close. Treat a key as fully effective only for a store created with it, or
after that verified rotation and purge.

## Backups and PITR

Base backups, WAL archives, and point-in-time restores copy the encrypted
bytes. Keep the storage key available for as long as any backup must be
restored. Backup verification opens the copy read-only with the configured
key and therefore exercises the same authentication path as a normal open.
Losing the key makes the data and every backup permanently unreadable.

## Operator path

With the database stopped:

```sh
sonic-cli --embedded --data /var/lib/sonicdb \
  --storage-key /etc/sonicdb/storage-new.key \
  --old-storage-key /etc/sonicdb/storage-old.key \
  --rotate-storage --retire-storage-keys
```

`--rotate-storage` rewrites every page, closes and checkpoints the store,
discards the now-redundant WAL segments, reopens the store, and then
`--retire-storage-keys` runs the active-only scan before removing old keys.
Only remove the old key file from the configuration after this command
succeeds. Retained backups may still require it.

To move a logical dataset into a fresh store, for example to rekey without
rewriting pages, rebuild into a new directory:

```sh
sonic-cli --embedded --data /var/lib/sonicdb \
  --storage-key /etc/sonicdb/storage-new.key \
  --old-storage-key /etc/sonicdb/storage-old.key \
  --rebuild-to /var/lib/sonicdb-rebuild
```

Check the rebuilt store, then move it into place while the source is stopped.
The CLI copies `audit.log` and `backup.json` when they exist; the storage API
itself copies only engine keys. The audit log remains a separate file and is
not covered by page/WAL storage encryption.

## Rotation

`StorageEngine::rotate_storage_key` rewrites every allocated page with a new
active key. It takes the write and checkpoint locks, flushes first, and copies
pages through the double-write staging area in bounded batches. A crash in the
middle leaves a readable mixture of old and new ciphertext because the process
retains both keys.

The new key is **not** written by the API. Before rotating:

1. Create the new 32-byte key file with mode 0600.
2. Keep the old key and add it to `storage.encryption_old_key_paths`.
3. Point `storage.encryption_key_path` at the new key and restart.
4. Call `rotate_storage_key` with the new key material.
5. Keep the old key configured until the log has rotated and an external
   verification proves no old ciphertext remains.

The rotation API itself does not rewrite old WAL segments. The operator path
closes the engine after a full checkpoint and calls `purge_closed_wal`, which
removes the redundant segments before reopening with the new key.
`StorageEngine::retire_old_storage_keys` removes old keys only after it has
scanned every page and every remaining WAL record with an active-only cipher
and found the staging area empty. If a log segment was not purged, it refuses.
The caller still has to remove the old key files from configuration after it
succeeds.

```toml
[storage]
encryption_key_path = "/etc/sonicdb/storage-new.key"
encryption_old_key_paths = ["/etc/sonicdb/storage-old.key"]
```

Column-encryption key rotation remains available through the keyring and is
independent of the storage key.

## Limits

- Page and WAL headers remain plaintext metadata.
- The key is held in process memory while the store is open.
- Encryption does not protect against a compromised host, process memory, or
  an attacker who can read the key file.
- Storage encryption does not encrypt the operator-visible file names, file
  sizes, page identifiers, LSNs, or staging page count.
- This batch includes page rotation, a closed-log purge, logical rebuild, and
  verified old-key retirement. It does not re-encrypt old WAL records in place
  and does not integrate an external key-management service.
- Retirement scans the live store only. A retained backup may still contain
  ciphertext from an old key; keep that key until the backup retention window
  closes. Removing a key file or a WAL file does not erase old ciphertext from
  underlying disk blocks or snapshots.
- `StorageEngine::rebuild_into` (CLI `--rebuild-to DIR`) rebuilds every
  logical key into a fresh store. A single tuple larger than the v2 tuple
  limit cannot be represented; rebuild does not create overflow pages.
