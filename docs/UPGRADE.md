# Upgrade and rollback boundaries

## On-disk format

The storage metadata carries a format version. The current build writes
version 3 and reads versions 2 and 3 (see `crates/sonic-storage/src/meta.rs`).
A version outside that range is refused rather than guessed at.

Pages carry a separate format version. This build writes and reads only page
format 2, which reserves a 32-byte encryption trailer. Page format 1 is
refused at open. A v1 store must be exported and reloaded with a v1-capable
build before upgrading; the current build has no v1 reader or in-place v1
migration path. `StorageEngine::rebuild_into` is a logical copy for v2 stores,
not a v1 reader.

The catalog carries `CATALOG_FORMAT`. A catalog that cannot be decoded is a
hard error; there is no best-effort partial load.

## Upgrade rehearsal

For a single-node deployment:

1. Stop writes and let readiness turn 503.
2. Call `Database::checkpoint` and take a base backup with
   `Database::backup_to`.
3. Archive WAL with `Database::archive_wal_to`; record the archive's last LSN.
4. Start the new binary against a copy of the data directory first.
5. Run the read, index, constraint, and transaction checks from the release
   suite against the copy.
6. Only then point the production data directory at the new binary.

## Rollback limits

Rolling back to an older binary is safe only while that binary accepts the
current on-disk format. A build that writes a newer format may not be readable
by the previous build; the version check is deliberately fail-closed. The
tested rollback path is a restore from the base backup plus WAL archive, not a
binary downgrade over a mutated data directory.

There is no zero-downtime rolling upgrade yet: one process owns the store. The
replacement process must wait for the old process to drain and release the
store lock.

## Automated rehearsal

`crates/sonic-query/tests/transactions.rs` contains
`an_older_format_rehearses_upgrade_and_backup_rollback`. The test:

1. writes a row, records its commit sequence, and takes a pre-upgrade backup;
2. rewrites the store's format marker to version 2 and reopens the store;
3. verifies the row survives and the marker is stamped back to version 3;
4. restores the pre-upgrade backup into a separate directory and verifies the
   row again.

Run it with:

```sh
cargo test -p sonic-query --test transactions \
  an_older_format_rehearses_upgrade_and_backup_rollback -- --nocapture
```

On the development host the full rehearsal completed in 115.7 ms. The test
uses a synthetic older marker rather than installing an older binary; a
multi-version binary rehearsal remains a release activity.

## Tests

The workspace tests cover reopen, crash-before-commit, crash-during-commit,
backup restore, logical PITR, base-backup plus WAL restore to a full and
intermediate LSN, and the automated format-marker upgrade plus backup rollback
rehearsal above. Cross-platform release qualification and a multi-version
binary rehearsal remain release blockers in the roadmap.
