//! Online administration: base backups, WAL archives, point-in-time restore,
//! audit-chain verification, and key rotation, against the running server.
//!
//! Every operation needs the manage privilege on the database it targets
//! (the `x-spyd-database` header selects it). No request names a filesystem
//! path: backups and archives are entries of the configured `backup_root`,
//! and storage key files are entries of `key_root`, each named by a single
//! file-name component. A restore never overwrites a live database; it builds
//! a new one, which the server then serves under its new name.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use spyd_core::SpydError;
use spyd_query::Database;
use spyd_query::database::RestorePoint;
use spyd_query::security::Session;

use crate::http::{HttpContext, HttpRequest, HttpResponse, classify, error_response, is_json};

fn fail(error: &SpydError, request_id: &str) -> HttpResponse {
    let (status, code) = classify(error);
    error_response(status, code, &error.to_string(), Some(request_id), None)
}

fn authorize(
    database: &Database,
    session: &Session,
    request_id: &str,
) -> std::result::Result<(), HttpResponse> {
    database.authorize_manage(session).map_err(|error| {
        error_response(403, "forbidden", &error.to_string(), Some(request_id), None)
    })
}

fn body<T: for<'de> Deserialize<'de>>(
    request: &HttpRequest,
    request_id: &str,
) -> std::result::Result<T, HttpResponse> {
    if !is_json(request.header("content-type")) {
        return Err(error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        ));
    }
    serde_json::from_slice(&request.body).map_err(|error| {
        error_response(
            400,
            "invalid_json",
            &error.to_string(),
            Some(request_id),
            None,
        )
    })
}

/// A single file-name component: letters, digits, `.`, `_`, `-`, not
/// starting with a dot, at most 128 bytes. Nothing that could leave the root.
fn valid_entry_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// The entry `name` of the root `label`, or the reason it cannot be used.
fn confined(
    root: Option<&Path>,
    label: &str,
    name: &str,
    request_id: &str,
) -> std::result::Result<PathBuf, HttpResponse> {
    let Some(root) = root else {
        return Err(error_response(
            409,
            "not_configured",
            &format!("the server has no `{label}` configured"),
            Some(request_id),
            None,
        ));
    };
    if !valid_entry_name(name) {
        return Err(error_response(
            400,
            "invalid_name",
            &format!(
                "`{name}` is not a valid entry name: use letters, digits, `.`, `_`, `-`, \
                 not starting with `.`"
            ),
            Some(request_id),
            None,
        ));
    }
    let root = root.canonicalize().map_err(|error| {
        error_response(
            500,
            "root_unavailable",
            &format!("`{label}` cannot be resolved: {error}"),
            Some(request_id),
            None,
        )
    })?;
    let path = root.join(name);
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(error_response(
                403,
                "unsafe_path",
                "symbolic-link entries are not allowed",
                Some(request_id),
                None,
            ));
        }
        Ok(_) => {
            let resolved = path.canonicalize().map_err(|error| {
                error_response(
                    403,
                    "unsafe_path",
                    &error.to_string(),
                    Some(request_id),
                    None,
                )
            })?;
            if !resolved.starts_with(&root) {
                return Err(error_response(
                    403,
                    "unsafe_path",
                    "entry escapes its configured root",
                    Some(request_id),
                    None,
                ));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error_response(
                500,
                "path_unreadable",
                &error.to_string(),
                Some(request_id),
                None,
            ));
        }
    }
    Ok(path)
}

fn reserve_destination(
    path: &Path,
    conflict: &str,
    request_id: &str,
) -> Result<crate::new_directory::NewDirectory, HttpResponse> {
    crate::new_directory::NewDirectory::create(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            error_response(
                409,
                conflict,
                "the destination already exists",
                Some(request_id),
                None,
            )
        } else {
            error_response(
                500,
                "destination_unavailable",
                &error.to_string(),
                Some(request_id),
                None,
            )
        }
    })
}

fn backup_root(context: &HttpContext) -> Option<PathBuf> {
    context.configuration.read().backup_root.clone()
}

fn key_root(context: &HttpContext) -> Option<PathBuf> {
    context.configuration.read().key_root.clone()
}

fn engine_config(
    context: &HttpContext,
    request_id: &str,
) -> std::result::Result<spyd_core::config::SpydConfig, HttpResponse> {
    context.databases.engine_config().ok_or_else(|| {
        error_response(
            409,
            "not_configured",
            "the server has no database directory",
            Some(request_id),
            None,
        )
    })
}

fn read_manifest(directory: &Path) -> Option<JsonValue> {
    read_manifest_file(&directory.join("backup.json"))
}

fn read_manifest_file(path: &Path) -> Option<JsonValue> {
    use std::io::Read;
    let file = spyd_storage::security::open_regular_file(path).ok()?;
    let mut bytes = Vec::new();
    file.take(1024 * 1024 + 1).read_to_end(&mut bytes).ok()?;
    if bytes.len() > 1024 * 1024 {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NameInput {
    name: String,
}

/// `GET /v1/admin/backups`: the base backups and WAL archives in `backup_root`.
pub(crate) fn backups_list(
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let Some(root) = backup_root(context) else {
        return error_response(
            409,
            "not_configured",
            "the server has no `backup_root` configured",
            Some(request_id),
            None,
        );
    };
    let mut backups = Vec::new();
    let mut archives = Vec::new();
    let entries = match std::fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(error) => {
            return error_response(
                500,
                "backup_root_unreadable",
                &error.to_string(),
                Some(request_id),
                None,
            );
        }
    };
    for entry in entries.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let path = entry.path();
        if !valid_entry_name(&name) || !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        if let Some(manifest) = read_manifest(&path) {
            backups.push(json!({ "name": name, "manifest": manifest }));
        } else if let Some(manifest) = read_manifest_file(&path.join("wal.json")) {
            archives.push(json!({ "name": name, "manifest": manifest }));
        }
    }
    backups.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    archives.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    HttpResponse::json_value(
        200,
        &json!({ "backups": backups, "wal_archives": archives }),
    )
}

/// `POST /v1/admin/backups`: take an online base backup into `backup_root`.
pub(crate) fn backup_create(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let input: NameInput = match body(request, request_id) {
        Ok(input) => input,
        Err(response) => return response,
    };
    let destination = match confined(
        backup_root(context).as_deref(),
        "backup_root",
        &input.name,
        request_id,
    ) {
        Ok(path) => path,
        Err(response) => return response,
    };
    let owned = match reserve_destination(&destination, "backup_exists", request_id) {
        Ok(owned) => owned,
        Err(response) => return response,
    };
    let started = std::time::Instant::now();
    if let Err(error) = database.backup_to(&destination) {
        return fail(&error, request_id);
    }
    owned.keep();
    HttpResponse::json_value(
        200,
        &json!({
            "name": input.name,
            "manifest": read_manifest(&destination),
            "elapsed_ms": started.elapsed().as_millis() as u64,
        }),
    )
}

/// `POST /v1/admin/backups/verify`: prove a base backup restores.
pub(crate) fn backup_verify(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let input: NameInput = match body(request, request_id) {
        Ok(input) => input,
        Err(response) => return response,
    };
    let source = match confined(
        backup_root(context).as_deref(),
        "backup_root",
        &input.name,
        request_id,
    ) {
        Ok(path) => path,
        Err(response) => return response,
    };
    let config = match engine_config(context, request_id) {
        Ok(config) => config,
        Err(response) => return response,
    };
    match Database::verify_backup(&source, &config) {
        Ok(report) => HttpResponse::json_value(
            200,
            &json!({
                "name": input.name,
                "verified": true,
                "sequence": report.sequence,
                "time_us": report.time,
                "floor": report.floor,
                "collections": report.collections,
                "rows": report.rows,
            }),
        ),
        Err(error) => fail(&error, request_id),
    }
}

/// `POST /v1/admin/wal/archive`: copy a consistent prefix of the live WAL
/// into a new archive in `backup_root`, for point-in-time restore.
pub(crate) fn wal_archive(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let input: NameInput = match body(request, request_id) {
        Ok(input) => input,
        Err(response) => return response,
    };
    let destination = match confined(
        backup_root(context).as_deref(),
        "backup_root",
        &input.name,
        request_id,
    ) {
        Ok(path) => path,
        Err(response) => return response,
    };
    let owned = match reserve_destination(&destination, "archive_exists", request_id) {
        Ok(owned) => owned,
        Err(response) => return response,
    };
    match database.archive_wal_to(&destination) {
        Ok(last_lsn) => {
            owned.keep();
            HttpResponse::json_value(200, &json!({ "name": input.name, "last_lsn": last_lsn }))
        }
        Err(error) => fail(&error, request_id),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RestoreInput {
    /// The base backup in `backup_root`.
    backup: String,
    /// A WAL archive in `backup_root` to roll the backup forward through.
    #[serde(default)]
    wal_archive: Option<String>,
    /// Restore to this commit sequence (with or without a WAL archive).
    #[serde(default)]
    lsn: Option<u64>,
    /// Restore to this time, in microseconds since the epoch (base backup
    /// history only).
    #[serde(default)]
    time_us: Option<i64>,
    /// The new database to create from the restore.
    database: String,
}

/// `POST /v1/admin/restore`: restore a backup (optionally rolled forward
/// through a WAL archive to an exact LSN) into a new database and serve it.
pub(crate) fn restore(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let input: RestoreInput = match body(request, request_id) {
        Ok(input) => input,
        Err(response) => return response,
    };
    let root = backup_root(context);
    let source = match confined(root.as_deref(), "backup_root", &input.backup, request_id) {
        Ok(path) => path,
        Err(response) => return response,
    };
    let archive = match &input.wal_archive {
        Some(name) => match confined(root.as_deref(), "backup_root", name, request_id) {
            Ok(path) => Some(path),
            Err(response) => return response,
        },
        None => None,
    };
    let point = match (&archive, input.lsn, input.time_us) {
        (Some(_), Some(lsn), None) => Ok(RestorePoint::Sequence(lsn)),
        (Some(_), _, _) => Err("a restore through a WAL archive needs exactly `lsn`"),
        (None, Some(lsn), None) => Ok(RestorePoint::Sequence(lsn)),
        (None, None, Some(time)) => Ok(RestorePoint::Timestamp(time)),
        (None, None, None) => Err("name the restore point with `lsn` or `time_us`"),
        (None, Some(_), Some(_)) => Err("name the restore point with `lsn` or `time_us`, not both"),
    };
    let point = match point {
        Ok(point) => point,
        Err(message) => {
            return error_response(
                400,
                "invalid_restore_point",
                message,
                Some(request_id),
                None,
            );
        }
    };
    let restored = context
        .databases
        .restore_database(&input.database, |directory, config| {
            match (&archive, point) {
                (Some(archive), RestorePoint::Sequence(lsn)) => {
                    Database::restore_to_lsn(&source, archive, directory, lsn, config)
                }
                _ => Database::restore_to(&source, directory, point, config),
            }
        });
    match restored {
        Ok(_) => HttpResponse::json_value(
            200,
            &json!({
                "database": input.database,
                "backup": input.backup,
                "wal_archive": input.wal_archive,
                "lsn": input.lsn,
                "time_us": input.time_us,
                "restored": true,
            }),
        ),
        Err(message) => error_response(409, "restore_failed", &message, Some(request_id), None),
    }
}

/// `GET /v1/admin/audit/verify`: verify the tamper-evident audit chain.
pub(crate) fn audit_verify(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    match database.verify_audit() {
        Ok(report) => HttpResponse::json_value(200, &json!({ "verified": true, "chain": report })),
        Err(SpydError::Corruption(message)) => HttpResponse::json_value(
            409,
            &json!({
                "verified": false,
                "error": { "code": "audit_chain_broken", "message": message },
            }),
        ),
        Err(error) => fail(&error, request_id),
    }
}

/// `GET /v1/admin/audit/events?limit=N`: the most recent records of the
/// tamper-evident audit log, newest first.
pub(crate) fn audit_events(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let limit = crate::apm_api::parse_query_map(&request.query)
        .get("limit")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(200)
        .clamp(1, 2000);
    match database.recent_audit(limit) {
        Ok(events) => HttpResponse::json_value(200, &json!({ "events": events })),
        Err(error) => fail(&error, request_id),
    }
}

/// `GET /v1/admin/identities`: who may sign in and which roles each holds,
/// from the server configuration. Secrets (tokens, password verifiers) are
/// never returned. Users from external directories are not listed; the
/// response says which directories are configured.
pub(crate) fn identities(
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let configuration = context.configuration.read();
    let mut people: Vec<JsonValue> = Vec::new();
    for identity in &configuration.tokens {
        people.push(json!({
            "user": identity.user,
            "roles": identity.roles,
            "tenant": identity.tenant,
            "sign_in": "token",
        }));
    }
    for identity in &configuration.scram {
        people.push(json!({
            "user": identity.user,
            "roles": identity.roles,
            "tenant": identity.tenant,
            "sign_in": "password",
        }));
    }
    let directories = &configuration.identity;
    let mut external: Vec<&str> = Vec::new();
    if directories.jwt.is_some() {
        external.push("jwt");
    }
    if !directories.oidc.is_empty() {
        external.push("oidc");
    }
    if !directories.saml.is_empty() {
        external.push("saml");
    }
    if !directories.ldap.is_empty() {
        external.push("ldap");
    }
    if !directories.kerberos.is_empty() {
        external.push("kerberos");
    }
    HttpResponse::json_value(
        200,
        &json!({ "identities": people, "external_directories": external }),
    )
}

/// `POST /v1/admin/keys/column/rotate`: a new column-encryption key, and
/// every stored encrypted value re-encrypted under it, online.
pub(crate) fn column_key_rotate(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    match database.rotate_keyring() {
        Ok(active) => {
            HttpResponse::json_value(200, &json!({ "rotated": true, "active_key": active }))
        }
        Err(error) => fail(&error, request_id),
    }
}

/// `POST /v1/admin/keys/column/retire`: drop column keys no value needs.
pub(crate) fn column_key_retire(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    match database.retire_old_keys() {
        Ok(retired) => HttpResponse::json_value(200, &json!({ "retired": retired })),
        Err(error) => fail(&error, request_id),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StorageKeyInput {
    /// The new key file, an entry of `key_root`.
    key_file: String,
}

/// `POST /v1/admin/keys/storage/rotate`: re-encrypt every page under the key
/// in `key_root/<key_file>`, online.
///
/// New log records use the new key at once; older log segments stay readable
/// through the retained keys until checkpoints release them. Before the next
/// restart the server configuration must name the new key as
/// `storage.encryption_key_path` and keep the previous one in
/// `storage.encryption_old_key_paths` until `keys/storage/retire` succeeds.
pub(crate) fn storage_key_rotate(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let input: StorageKeyInput = match body(request, request_id) {
        Ok(input) => input,
        Err(response) => return response,
    };
    let key_file = match confined(
        key_root(context).as_deref(),
        "key_root",
        &input.key_file,
        request_id,
    ) {
        Ok(path) => path,
        Err(response) => return response,
    };
    match database
        .engine()
        .rotate_storage_key_from_regular_file(&key_file)
    {
        Ok(pages) => HttpResponse::json_value(
            200,
            &json!({
                "rotated": true,
                "reencrypted_pages": pages,
                "next_steps": "set storage.encryption_key_path to the new key and keep the previous key in \
                               storage.encryption_old_key_paths until /v1/admin/keys/storage/retire succeeds",
            }),
        ),
        Err(error) => fail(&error, request_id),
    }
}

/// `POST /v1/admin/keys/storage/retire`: prove no page or log record needs
/// an old storage key, then drop the old keys from the live key set.
pub(crate) fn storage_key_retire(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    // Checkpoint first, so log segments written under the old key are
    // released and the proof can succeed without waiting for a flush.
    if let Err(error) = database.engine().flush() {
        return fail(&error, request_id);
    }
    match database.engine().retire_old_storage_keys() {
        Ok(retired) => HttpResponse::json_value(
            200,
            &json!({
                "retired": retired,
                "next_steps": "remove the retired key files from storage.encryption_old_key_paths",
            }),
        ),
        Err(error) => fail(&error, request_id),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DatabaseInput {
    name: String,
}

/// `GET /v1/admin/databases`: the databases this server serves.
pub(crate) fn databases_list(
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let default = context.databases.default_name().to_owned();
    let mut names = context.databases.names();
    names.sort();
    let databases: Vec<JsonValue> = names
        .into_iter()
        .map(|name| json!({ "name": name, "default": name == default }))
        .collect();
    HttpResponse::json_value(200, &json!({ "databases": databases }))
}

/// `POST /v1/admin/databases`: create a database; its roles are copied from
/// the database the request runs against.
pub(crate) fn database_create(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let input: DatabaseInput = match body(request, request_id) {
        Ok(input) => input,
        Err(response) => return response,
    };
    match context.databases.create_database(&input.name, database) {
        Ok(_) => HttpResponse::json_value(200, &json!({ "name": input.name, "created": true })),
        Err(message) => error_response(
            409,
            "database_create_failed",
            &message,
            Some(request_id),
            None,
        ),
    }
}

/// `DELETE /v1/admin/databases/{name}`: drop a database and its files. The
/// default database and a database in use are refused.
pub(crate) fn database_drop(
    path: &str,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = authorize(database, session, request_id) {
        return response;
    }
    let name = path.trim_start_matches("/v1/admin/databases/");
    match context.databases.drop_database(name) {
        Ok(()) => HttpResponse::json_value(200, &json!({ "name": name, "dropped": true })),
        Err(message) => error_response(
            409,
            "database_drop_failed",
            &message,
            Some(request_id),
            None,
        ),
    }
}
