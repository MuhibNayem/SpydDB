//! The standalone SpydDB server.
//!
//! Start it with a JSON configuration:
//!
//! ```sh
//! spyd-server --config /etc/spyd/server.json
//! ```
//!
//! The process validates the configuration, opens the store, optionally
//! provisions a bootstrap role, starts the listener and metrics endpoint, and
//! drains gracefully on SIGINT or SIGTERM.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use signal_hook::consts::{SIGINT, SIGTERM};
#[cfg(not(windows))]
use signal_hook::iterator::Signals;
use spyd_core::SpydResult;
use spyd_query::Database;
use spyd_server::{ScramVerifier, Server, ServerFileConfig};

struct Arguments {
    config: Option<PathBuf>,
    check: bool,
    print_bootstrap_digest: bool,
    hash_password: Option<String>,
    iterations: u32,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("spyd-server: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> SpydResult<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .init();
    let arguments = arguments()?;
    if let Some(user) = arguments.hash_password {
        let mut password = String::new();
        std::io::stdin().read_line(&mut password)?;
        let password = password.trim_end_matches(['\r', '\n']);
        if password.is_empty() {
            return Err(spyd_core::SpydError::InvalidArgument(
                "the password cannot be empty".to_owned(),
            ));
        }
        let verifier = ScramVerifier::new_password(password, arguments.iterations)?;
        let value = serde_json::json!({ "user": user, "verifier": verifier });
        println!(
            "{}",
            serde_json::to_string_pretty(&value).map_err(|error| {
                spyd_core::SpydError::Internal(format!(
                    "the SCRAM verifier cannot be printed: {error}"
                ))
            })?
        );
        return Ok(());
    }
    let configuration = ServerFileConfig::load(arguments.config.as_deref().ok_or_else(|| {
        spyd_core::SpydError::InvalidArgument("--config is required".to_owned())
    })?)?;
    if arguments.check {
        println!("configuration is valid");
        return Ok(());
    }
    if arguments.print_bootstrap_digest {
        let engine = configuration.engine_config();
        // The image as it is: a replicated store is never seeded before its
        // group starts (the leader creates the bootstrap role afterwards),
        // so fresh voters all share the empty image.
        let database = Database::open(&engine)?;
        let digest: String = spyd_raft::state_digest(database.engine())?
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        println!("{digest}");
        // Each replicated group database starts from its own empty image.
        if let Some(raft) = &configuration.raft {
            for group in &raft.groups {
                let directory = tempfile_directory(&engine, &group.database)?;
                let mut group_engine = engine.clone();
                group_engine.storage.data_dir = directory.clone();
                let group_database = Database::open(&group_engine)?;
                let digest: String = spyd_raft::state_digest(group_database.engine())?
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect();
                drop(group_database);
                let _ = std::fs::remove_dir_all(&directory);
                println!("group {} {} {digest}", group.group_id, group.database);
            }
        }
        return Ok(());
    }
    spyd_server::harden_process_before_open()?;
    let engine = configuration.engine_config();
    let database = Arc::new(Database::open(&engine)?);
    spyd_server::drop_remaining_capabilities()?;
    for quota in &configuration.tenant_quotas {
        database.set_tenant_quota(quota.tenant, quota.max_bytes, quota.max_rows);
        database.set_tenant_query_limits(
            quota.tenant,
            quota.max_query_memory,
            quota.max_query_time_millis,
            quota.max_result_rows,
        );
    }
    // A standalone store is seeded now. A replicated one is not: a write
    // before its group starts would make each voter's image different (every
    // version carries its commit time), so the leader seeds it once replication
    // runs, and the write reaches every voter through the log.
    if configuration.raft.is_none()
        && let Some(role) = &configuration.bootstrap_role
    {
        bootstrap(&database, role)?;
    }
    // Replication, when this node says it is one of a cluster. It is started
    // before background maintenance tasks and the listener so that no local
    // background writer (such as version GC) can mutate the store before the
    // bootstrap digest check and so every write is committed through consensus.
    // Every replicated group database is opened before any group starts, so
    // the whole node joins its groups at once over one peer transport.
    let replication = match &configuration.raft {
        Some(files) => {
            let mut groups = Vec::with_capacity(files.groups.len());
            for group in files
                .groups
                .iter()
                .filter(|group| group.voters.contains(&files.id))
            {
                let mut group_engine = engine.clone();
                group_engine.storage.data_dir =
                    engine.storage.data_dir.join("groups").join(&group.database);
                let group_database = Database::open(&group_engine)?;
                groups.push((group.database.clone(), Arc::new(group_database)));
            }
            let cluster = files.start_replication(&database, &groups)?;
            println!(
                "replication node {} of cluster {} on {} ({} group(s) besides the main database)",
                files.id,
                files.cluster_id,
                files.peer_bind,
                groups.len()
            );
            Some(Arc::new(cluster))
        }
        None => None,
    };
    let _archiver = configuration
        .wal_archive_dir
        .as_ref()
        .map(|directory| {
            database.start_wal_archiver(
                directory.clone(),
                Duration::from_secs(configuration.wal_archive_interval_secs),
            )
        })
        .transpose()?;
    let _version_gc = if engine.transaction.version_retention.is_zero() {
        None
    } else {
        Some(database.start_version_gc(
            engine.transaction.gc_interval,
            engine.transaction.version_retention,
        )?)
    };
    let _storage_tiering = configuration
        .tiering_interval_secs
        .map(|seconds| {
            database.start_storage_tiering(
                Duration::from_secs(seconds),
                engine.storage.hot_cold_threshold,
                configuration.tiering_batch_rows.unwrap_or(128),
            )
        })
        .transpose()?;
    let _materialized_refresh = configuration
        .materialized_refresh_interval_secs
        .map(|seconds| database.start_materialized_refresh(Duration::from_secs(seconds)))
        .transpose()?;
    let _lifecycle = configuration
        .lifecycle_interval_secs
        .map(|seconds| database.start_lifecycle(Duration::from_secs(seconds)))
        .transpose()?;
    let _transforms = configuration
        .transform_interval_secs
        .map(|seconds| database.start_transforms(Duration::from_secs(seconds)))
        .transpose()?;
    let _pipelines = configuration
        .pipeline_interval_secs
        .map(|seconds| database.start_pipelines(Duration::from_secs(seconds)))
        .transpose()?;
    let _stream_jobs = configuration
        .stream_job_interval_secs
        .map(|seconds| database.start_stream_jobs(Duration::from_secs(seconds)))
        .transpose()?;
    let secure_http = engine.network.tls_enabled;
    let bootstrap_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    if let (Some(cluster), Some(role)) = (&replication, &configuration.bootstrap_role) {
        let mut targets = vec![Arc::clone(&database)];
        targets.extend(cluster.group_databases().into_iter().map(|(_, db)| db));
        for target in targets {
            spawn_replicated_bootstrap(target, role.clone(), Arc::clone(&bootstrap_stop))?;
        }
    }
    let mut databases = spyd_server::Databases::new("spyddb", Arc::clone(&database));
    if let Some(cluster) = &replication {
        for (name, group_database) in cluster.group_databases() {
            databases = databases.with(name, group_database);
        }
    }
    let server = Server::start_with_databases(databases, engine, configuration.server_config())?;
    if let Some(cluster) = &replication {
        server.attach_replication(Arc::clone(cluster));
    }
    println!("SpydWire listening on {}", server.address());
    if let Some(address) = server.pgwire_address() {
        println!("PostgreSQL wire listening on {address}");
    }
    if let Some(address) = server.http_address() {
        println!(
            "HTTP query API listening on {}://{address}",
            if secure_http { "https" } else { "http" }
        );
    }
    if let Some(metrics) = server.metrics_address() {
        println!("health and metrics on http://{metrics}");
    }
    wait_for_shutdown()?;
    server.drain();
    let started = std::time::Instant::now();
    while server.active_requests() > 0 && started.elapsed() < Duration::from_secs(30) {
        std::thread::sleep(Duration::from_millis(20));
    }
    server.shutdown();
    bootstrap_stop.store(true, std::sync::atomic::Ordering::Release);
    if let Some(cluster) = &replication {
        cluster.shutdown();
    }
    Ok(())
}

/// Create `role` on a replicated database once this node can write it.
///
/// Only the group leader passes the quorum barrier, so the role is written by
/// one node, through the log, and reaches every voter. A follower keeps
/// waiting until the replicated role is visible to it or the server stops.
fn spawn_replicated_bootstrap(
    database: Arc<Database>,
    role: String,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> SpydResult<()> {
    std::thread::Builder::new()
        .name("spyd-bootstrap-role".to_owned())
        .spawn(move || {
            while !stop.load(std::sync::atomic::Ordering::Acquire) {
                if database.engine().replication_read_barrier().is_ok() {
                    match bootstrap(&database, &role) {
                        Ok(()) => return,
                        Err(error) => {
                            eprintln!("the bootstrap role cannot be created yet: {error}")
                        }
                    }
                } else if database
                    .catalog()
                    .security()
                    .roles
                    .contains_key(role.as_str())
                {
                    return;
                }
                std::thread::sleep(Duration::from_millis(250));
            }
        })
        .map(|_| ())
        .map_err(|error| {
            spyd_core::SpydError::Internal(format!("the bootstrap worker cannot start: {error}"))
        })
}

/// A scratch directory for computing a group's bootstrap digest.
fn tempfile_directory(
    engine: &spyd_core::config::SpydConfig,
    name: &str,
) -> spyd_core::SpydResult<std::path::PathBuf> {
    let directory = engine
        .storage
        .data_dir
        .join(".bootstrap-digest")
        .join(format!("{name}-{}", std::process::id()));
    if directory.exists() {
        std::fs::remove_dir_all(&directory)?;
    }
    std::fs::create_dir_all(&directory)?;
    Ok(directory)
}

/// Block until the operating system asks this process to stop.
///
/// Unix takes `signal_hook`'s blocking iterator. Windows has no `iterator`
/// module at all — `signal-hook` compiles it out, so importing it fails to
/// build — and the same request is instead recorded in an atomic flag by the
/// handler and polled here. Both paths drain the server identically; only the
/// wait differs.
#[cfg(not(windows))]
fn wait_for_shutdown() -> SpydResult<()> {
    let mut signals = Signals::new([SIGINT, SIGTERM])?;
    if let Some(signal) = signals.forever().next() {
        println!("received signal {signal}; draining");
    }
    Ok(())
}

/// Block until the operating system asks this process to stop.
#[cfg(windows)]
fn wait_for_shutdown() -> SpydResult<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let requested = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(SIGINT, Arc::clone(&requested))?;
    signal_hook::flag::register(SIGTERM, Arc::clone(&requested))?;
    while !requested.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(50));
    }
    println!("received stop request; draining");
    Ok(())
}

fn bootstrap(database: &Database, role: &str) -> SpydResult<()> {
    let catalog = database.catalog();
    if catalog.security().roles.contains_key(role) {
        return Ok(());
    }
    database.execute(&format!(
        "create role {role} {{ grant all on database(*) grant all on system(*) }}"
    ))?;
    eprintln!("created bootstrap role `{role}`");
    Ok(())
}

fn arguments() -> SpydResult<Arguments> {
    let mut arguments = std::env::args().skip(1);
    let mut config = None;
    let mut check = false;
    let mut print_bootstrap_digest = false;
    let mut hash_password = None;
    let mut iterations = 600_000u32;
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--config" | "-c" => {
                config = Some(PathBuf::from(arguments.next().ok_or_else(|| {
                    spyd_core::SpydError::InvalidArgument("--config needs a file path".to_owned())
                })?));
            }
            "--check" => check = true,
            "--print-bootstrap-digest" => print_bootstrap_digest = true,
            "--hash-password" => {
                hash_password = Some(arguments.next().ok_or_else(|| {
                    spyd_core::SpydError::InvalidArgument(
                        "--hash-password needs a user name".to_owned(),
                    )
                })?);
            }
            "--iterations" => {
                iterations = arguments
                    .next()
                    .ok_or_else(|| {
                        spyd_core::SpydError::InvalidArgument(
                            "--iterations needs a number".to_owned(),
                        )
                    })?
                    .parse()
                    .map_err(|_| {
                        spyd_core::SpydError::InvalidArgument(
                            "--iterations must be a number".to_owned(),
                        )
                    })?;
            }
            "--help" | "-h" => {
                println!(
                    "usage: spyd-server --config FILE [--check | --print-bootstrap-digest]\n\
                     or:    spyd-server --hash-password USER [--iterations N] < password.txt\n\
                     The JSON file contains data_dir, environment, bind_address, port,\n\
                     metrics_bind, http_bind, max_connections, tls, tokens, scram, and\n\
                     optional bootstrap_role."
                );
                std::process::exit(0);
            }
            other => {
                return Err(spyd_core::SpydError::InvalidArgument(format!(
                    "unknown option `{other}`"
                )));
            }
        }
    }
    Ok(Arguments {
        config,
        check,
        print_bootstrap_digest,
        hash_password,
        iterations,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use spyd_core::config::SpydConfig;
    use spyd_query::security::Session;
    use tempfile::TempDir;

    #[test]
    fn the_bootstrap_role_can_run_system_reports() {
        let directory = TempDir::new().unwrap();
        let mut configuration = SpydConfig::default();
        configuration.storage.data_dir = directory.path().join("store");
        let database = Database::open(&configuration).unwrap();
        bootstrap(&database, "admin").unwrap();
        let session = Session::new("admin", ["admin"]);
        database
            .execute_as(&session, "system | stats wal")
            .expect("the bootstrap role must be able to read system reports");
    }

    #[test]
    fn bootstrap_digest_is_deterministic_for_fresh_and_seeded_nodes() {
        let dir_a = TempDir::new().unwrap();
        let dir_b = TempDir::new().unwrap();
        let mut cfg_a = SpydConfig::default();
        cfg_a.storage.data_dir = dir_a.path().join("store");
        let mut cfg_b = SpydConfig::default();
        cfg_b.storage.data_dir = dir_b.path().join("store");

        let db_a = Database::open(&cfg_a).unwrap();
        let db_b = Database::open(&cfg_b).unwrap();
        assert_eq!(
            spyd_raft::state_digest(db_a.engine()).unwrap(),
            spyd_raft::state_digest(db_b.engine()).unwrap(),
            "freshly opened stores have identical bootstrap digests"
        );

        // Seeding a bootstrap role and shipping that image to peers produces an
        // identical digest, and running `bootstrap` again is an idempotent no-op.
        bootstrap(&db_a, "admin").unwrap();
        let seeded_digest = spyd_raft::state_digest(db_a.engine()).unwrap();
        let seed_backup = dir_a.path().join("seed");
        db_a.backup_to(&seed_backup).unwrap();

        let mut cfg_peer = SpydConfig::default();
        cfg_peer.storage.data_dir = seed_backup;
        let db_peer = Database::open(&cfg_peer).unwrap();
        bootstrap(&db_peer, "admin").unwrap();
        assert_eq!(
            seeded_digest,
            spyd_raft::state_digest(db_peer.engine()).unwrap(),
            "seeded peer preserves the exact bootstrap digest"
        );
    }
}
