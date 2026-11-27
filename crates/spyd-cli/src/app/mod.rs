//! The `spyd` command line.
//!
//! `spyd sql`, `spyd shell`, and one subcommand per server API, with named
//! connection profiles, SCRAM/password/token/session authentication, mutual
//! TLS, SpydWire/HTTP/gRPC/embedded targets, and table/JSON/NDJSON/CSV/TSV/YAML
//! output. The original flag interface (`--query`, `--embedded`, `--dump`,
//! ...) still works unchanged.

pub mod api;
pub mod connection;
pub mod error;
pub mod http;
pub mod output;
pub mod profile;
pub mod result;
pub mod shell;
pub mod statements;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, CommandFactory, Parser, Subcommand};
use serde_json::{Value as JsonValue, json};
use spyd_core::types::datum::Value;

use connection::{Credential, Interrupt, Session, Target};
use error::{CliError, CliResult};
use http::HttpEndpoint;
use output::{Format, Printer};
use profile::{CachedSession, ConfigFile, Profile};

use crate::tls::TlsSettings;

/// The SpydDB command line.
#[derive(Parser, Debug)]
#[command(
    name = "spyd",
    version,
    about = "The SpydDB command line: an interactive shell, scripting, and every server API",
    long_about = None,
    after_help = "Targets: spydwire://host:5433, spydwires://host:5433 (TLS), http(s)://host:8080, \
                  grpc(s)://host:50051, embedded:<dir>.\nExit codes: 0 ok, 1 server error, 2 usage, \
                  3 authentication, 4 not found, 5 connection, 130 interrupted."
)]
pub struct Cli {
    #[command(flatten)]
    pub global: Global,
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Options every command accepts.
#[derive(Args, Debug, Clone, Default)]
pub struct Global {
    /// The connection profile to use.
    #[arg(long, short = 'P', env = "SPYD_PROFILE", global = true)]
    pub profile: Option<String>,
    /// The statement target URL.
    #[arg(long, env = "SPYD_URL", global = true)]
    pub url: Option<String>,
    /// The HTTP API URL for administration, search, and cancel.
    #[arg(
        long = "http",
        env = "SPYD_HTTP_URL",
        global = true,
        value_name = "URL"
    )]
    pub http: Option<String>,
    /// The database to use.
    #[arg(long, short = 'd', env = "SPYD_DATABASE", global = true)]
    pub database: Option<String>,
    /// A bearer token (prefer the SPYD_TOKEN environment variable).
    #[arg(long, env = "SPYD_TOKEN", hide_env_values = true, global = true)]
    pub token: Option<String>,
    /// The user for SCRAM or password authentication.
    #[arg(long, short = 'U', env = "SPYD_USER", global = true)]
    pub user: Option<String>,
    /// How to authenticate.
    #[arg(long, value_enum, env = "SPYD_AUTH", global = true)]
    pub auth: Option<AuthMode>,
    /// PEM CA that verifies the server (the system trust store when absent).
    #[arg(long, env = "SPYD_CA", global = true)]
    pub ca: Option<PathBuf>,
    /// The name the server certificate must carry.
    #[arg(long, env = "SPYD_SERVER_NAME", global = true)]
    pub server_name: Option<String>,
    /// PEM client certificate, for mutual TLS.
    #[arg(long, env = "SPYD_CERT", global = true)]
    pub cert: Option<PathBuf>,
    /// PEM client key, for mutual TLS.
    #[arg(long, env = "SPYD_KEY", global = true)]
    pub key: Option<PathBuf>,
    /// The output format.
    #[arg(long, short = 'o', value_enum, env = "SPYD_OUTPUT", global = true)]
    pub output: Option<Format>,
    /// Leave out the header row.
    #[arg(long, global = true)]
    pub no_header: bool,
    /// Text shown for null in tables.
    #[arg(long, global = true, value_name = "TEXT")]
    pub null: Option<String>,
    /// Seconds one request may take.
    #[arg(long, env = "SPYD_TIMEOUT", global = true)]
    pub timeout: Option<u64>,
    /// Print only results (no row counts, timings, or notices).
    #[arg(long, short = 'q', global = true)]
    pub quiet: bool,
    /// Never page long output.
    #[arg(long, global = true)]
    pub no_pager: bool,
}

/// How to authenticate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum AuthMode {
    /// A bearer token or JWT (`--token` or SPYD_TOKEN).
    Token,
    /// SCRAM-SHA-256 with `--user` and a password (SpydWire).
    Scram,
    /// A user and password checked by the server (SpydWire, over TLS).
    Password,
    /// The session token cached by `spyd login`.
    Session,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Run statements (SpydQL or SQL) from arguments, files, or standard input.
    Sql(SqlArgs),
    /// The interactive shell.
    Shell,
    /// The server's health (no credential needed).
    Health,
    /// Who you are connected as, and to what.
    Whoami,
    /// Exchange a user and password for a cached session token (HTTP).
    Login {
        /// Read the password from this environment variable instead of a prompt.
        #[arg(long, value_name = "VAR")]
        password_env: Option<String>,
    },
    /// Revoke and forget the cached session token.
    Logout,
    /// Connection profiles.
    #[command(subcommand)]
    Config(ConfigCommand),
    /// Databases: list, create, drop.
    #[command(subcommand)]
    Db(api::DatabaseCommand),
    /// The catalog: collections, fields, indexes, roles, and more.
    Catalog {
        /// Show only this object.
        name: Option<String>,
    },
    /// Server statistics (storage, WAL, buffer pool, queries).
    Stats,
    /// Running statements, and cancelling one.
    #[command(subcommand)]
    Query(QueryCommand),
    /// Full-text search across collections.
    Search(api::SearchArgs),
    /// Term suggestions for a prefix.
    Suggest(api::SuggestArgs),
    /// Stream a query's rows to a file (CSV, JSON, NDJSON; gzip).
    Export(ExportArgs),
    /// Online base backups, WAL archives, and point-in-time restore.
    #[command(subcommand)]
    Backup(api::BackupCommand),
    /// The tamper-evident audit log.
    #[command(subcommand)]
    Audit(AuditCommand),
    /// Online key rotation.
    #[command(subcommand)]
    Keys(api::KeyCommand),
    /// Sharding, Raft groups, distributed transactions, links, CCR, and DR.
    #[command(subcommand)]
    Cluster(api::ClusterCommand),
    /// Primary/standby replication and fencing.
    #[command(subcommand)]
    Replication(api::ReplicationCommand),
    /// Alert channels, rules, and events.
    #[command(subcommand)]
    Alerts(api::AlertCommand),
    /// Service-level objectives.
    #[command(subcommand)]
    Slo(api::SloCommand),
    /// Traces, services, errors, profiles, RUM, sampling, synthetics.
    #[command(subcommand)]
    Apm(api::ApmCommand),
    /// Send OTLP telemetry from a file.
    #[command(subcommand)]
    Otlp(api::OtlpCommand),
    /// Call any API endpoint.
    Api(api::RawCall),
    /// Print a shell completion script.
    Completions {
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },
}

#[derive(Args, Debug, Clone)]
pub struct SqlArgs {
    /// Statements to run (`;` separates several).
    pub statements: Vec<String>,
    /// Run the statements in these files (`-` is standard input).
    #[arg(long = "file", short = 'f')]
    pub files: Vec<PathBuf>,
    /// A positional parameter as JSON (`$1`, `$2`, ...; repeatable).
    #[arg(long = "param", short = 'p', value_name = "JSON")]
    pub parameters: Vec<String>,
    /// Keep going after a failed statement.
    #[arg(long)]
    pub continue_on_error: bool,
    /// Run everything in one explicit transaction (SpydWire).
    #[arg(long)]
    pub single_transaction: bool,
    /// Print each statement's execution time.
    #[arg(long)]
    pub timing: bool,
}

#[derive(Subcommand, Debug, Clone)]
pub enum ConfigCommand {
    /// The profiles, and which is current.
    List,
    /// One profile's settings (secrets are never stored).
    Show { name: Option<String> },
    /// Make a profile the default.
    Use { name: String },
    /// Create or update a profile from the connection flags given.
    Set { name: String },
    /// Remove a profile.
    Delete { name: String },
    /// Where the config file is.
    Path,
}

#[derive(Subcommand, Debug, Clone)]
pub enum QueryCommand {
    /// Statements running now.
    Active,
    /// Cancel a running statement by its query id (HTTP).
    Cancel { query_id: u64 },
}

#[derive(Subcommand, Debug, Clone)]
pub enum AuditCommand {
    /// Verify the hash chain of the audit log.
    Verify,
}

#[derive(Args, Debug, Clone)]
pub struct ExportArgs {
    /// The query whose rows are exported.
    pub query: String,
    /// The file to write.
    #[arg(long = "to")]
    pub to: PathBuf,
    /// `csv`, `json`, or `ndjson` (from the extension when omitted).
    #[arg(long)]
    pub format: Option<String>,
    #[arg(long)]
    pub gzip: bool,
    #[arg(long)]
    pub overwrite: bool,
}

/// Everything a command needs, resolved from flags, environment, and profile.
pub struct Context {
    pub profile_name: Option<String>,
    pub target: Target,
    pub http_url: Option<String>,
    pub database: Option<String>,
    pub credential: Credential,
    pub tls: TlsSettings,
    pub timeout: Duration,
    pub printer: Printer,
    pub page: bool,
    pub quiet: bool,
}

fn prompt_password(user: &str) -> CliResult<String> {
    if let Ok(password) = std::env::var("SPYD_PASSWORD") {
        return Ok(password);
    }
    rpassword::prompt_password(format!("Password for {user}: "))
        .map_err(|error| CliError::Usage(format!("no password: {error}")))
}

impl Context {
    /// Resolve the context for `global`.
    pub fn resolve(global: &Global) -> CliResult<Context> {
        let config = ConfigFile::load()?;
        let (profile_name, profile) = config.select(global.profile.as_deref())?;
        Context::from_parts(global, profile_name, &profile)
    }

    fn from_parts(
        global: &Global,
        profile_name: Option<String>,
        profile: &Profile,
    ) -> CliResult<Context> {
        let url = global
            .url
            .clone()
            .or_else(|| profile.url.clone())
            .unwrap_or_else(|| "spydwire://127.0.0.1:5433".to_owned());
        let target = Target::parse(&url)?;
        let http_url = global
            .http
            .clone()
            .or_else(|| profile.http.clone())
            .or_else(|| match &target {
                Target::Http(url) => Some(url.clone()),
                _ => None,
            });
        let tls = TlsSettings {
            ca: global.ca.clone().or_else(|| profile.ca.clone()),
            server_name: global
                .server_name
                .clone()
                .or_else(|| profile.server_name.clone()),
            client_certificate: global.cert.clone().or_else(|| profile.cert.clone()),
            client_key: global.key.clone().or_else(|| profile.key.clone()),
        };
        let user = global.user.clone().or_else(|| profile.user.clone());
        let auth = match global.auth {
            Some(auth) => Some(auth),
            None => match profile.auth.as_deref() {
                Some("token") => Some(AuthMode::Token),
                Some("scram") => Some(AuthMode::Scram),
                Some("password") => Some(AuthMode::Password),
                Some("session") => Some(AuthMode::Session),
                Some(other) => {
                    return Err(CliError::Usage(format!(
                        "the profile's auth `{other}` is not token, scram, password, or session"
                    )));
                }
                None => None,
            },
        };
        let token = global.token.clone().or_else(|| {
            profile
                .token_env
                .as_deref()
                .and_then(|variable| std::env::var(variable).ok())
        });
        let password = |user: &str| -> CliResult<String> {
            match profile.password_env.as_deref() {
                Some(variable) => std::env::var(variable).map_err(|_| {
                    CliError::Usage(format!("the environment variable `{variable}` is not set"))
                }),
                None => prompt_password(user),
            }
        };
        let credential = match (auth, &token, &user) {
            (Some(AuthMode::Session), _, _) => match CachedSession::load(profile_name.as_deref()) {
                Some(session) => Credential::Token(session.token),
                None => {
                    return Err(CliError::Auth(
                        "no cached session; run `spyd login`".to_owned(),
                    ));
                }
            },
            (Some(AuthMode::Token), Some(token), _) => Credential::Token(token.clone()),
            (Some(AuthMode::Token), None, _) => {
                return Err(CliError::Auth(
                    "no token: pass --token or set SPYD_TOKEN".to_owned(),
                ));
            }
            (Some(AuthMode::Scram), _, Some(user)) => Credential::Scram {
                user: user.clone(),
                password: password(user)?,
            },
            (Some(AuthMode::Password), _, Some(user)) => Credential::Password {
                user: user.clone(),
                password: password(user)?,
            },
            (Some(AuthMode::Scram | AuthMode::Password), _, None) => {
                return Err(CliError::Usage(
                    "SCRAM and password authentication need --user".to_owned(),
                ));
            }
            (None, Some(token), _) => Credential::Token(token.clone()),
            (None, None, _) => match CachedSession::load(profile_name.as_deref()) {
                Some(session) => Credential::Token(session.token),
                None => match &user {
                    Some(user) if matches!(target, Target::Wire { .. }) => Credential::Scram {
                        user: user.clone(),
                        password: password(user)?,
                    },
                    _ => Credential::None,
                },
            },
        };
        let format = match global.output {
            Some(format) => format,
            None => match profile.output.as_deref() {
                Some(name) => Format::from_name(name)
                    .ok_or_else(|| CliError::Usage(format!("`{name}` is not an output format")))?,
                None => {
                    if output::stdout_is_terminal() {
                        Format::Table
                    } else {
                        Format::Tsv
                    }
                }
            },
        };
        Ok(Context {
            profile_name,
            target,
            http_url,
            database: global.database.clone().or_else(|| profile.database.clone()),
            credential,
            tls,
            timeout: Duration::from_secs(global.timeout.or(profile.timeout_secs).unwrap_or(60)),
            printer: Printer {
                format,
                null: global.null.clone().unwrap_or_default(),
                header: !global.no_header,
                footer: !global.quiet,
            },
            page: !global.no_pager,
            quiet: global.quiet,
        })
    }

    /// The HTTP API, with the credential and database applied.
    pub fn http(&self) -> CliResult<HttpEndpoint> {
        let url = self.http_url.clone().ok_or_else(|| {
            CliError::Usage(
                "this command uses the HTTP API: pass --http URL, set SPYD_HTTP_URL, or set `http` \
                 in the profile"
                    .to_owned(),
            )
        })?;
        let mut endpoint = HttpEndpoint::parse(&url, &self.tls, self.timeout)?;
        endpoint.token = match &self.credential {
            Credential::Token(token) => Some(token.clone()),
            Credential::None => None,
            Credential::Scram { .. } | Credential::Password { .. } => {
                return Err(CliError::Auth(
                    "the HTTP API takes a bearer token: run `spyd login` or pass --token"
                        .to_owned(),
                ));
            }
        };
        endpoint.database = self.database.clone();
        Ok(endpoint)
    }

    /// A statement session on the target.
    pub fn session(&self) -> CliResult<Box<dyn Session>> {
        connection::open(
            &self.target,
            &self.credential,
            &self.tls,
            self.database.as_deref(),
            self.timeout,
        )
    }

    fn print_json(&self, value: &JsonValue) -> CliResult<()> {
        output::emit(&self.printer.json(value), self.page)
    }
}

/// The program entry point shared by `spyd` and `spyd-cli`.
pub fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    if is_legacy(&args) {
        return crate::legacy::main_with(args);
    }
    let cli = Cli::parse_from(&args);
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("spyd: {error}");
            error.exit_code()
        }
    }
}

const LEGACY_FLAGS: &[&str] = &[
    "--query",
    "--embedded",
    "--interactive",
    "-i",
    "--dump",
    "--restore",
    "--dump-sql",
    "--restore-sql",
    "--export",
    "--export-format",
    "--export-compress",
    "--export-columns",
    "--export-no-header",
    "--export-overwrite",
    "--keyring",
    "--rotate-keyring",
    "--retire-old-keys",
    "--storage-key",
    "--old-storage-key",
    "--rotate-storage",
    "--retire-storage-keys",
    "--rebuild-to",
    "--data",
    "--address",
];

/// The original interface is used when the arguments are only its flags.
fn is_legacy(args: &[String]) -> bool {
    let subcommands: Vec<String> = Cli::command()
        .get_subcommands()
        .map(|command| command.get_name().to_owned())
        .collect();
    let has_subcommand = args.iter().skip(1).any(|arg| subcommands.contains(arg));
    !has_subcommand
        && args
            .iter()
            .skip(1)
            .any(|arg| LEGACY_FLAGS.contains(&arg.as_str()))
}

fn parse_parameter(text: &str) -> CliResult<Value> {
    let value: JsonValue =
        serde_json::from_str(text).unwrap_or_else(|_| JsonValue::String(text.to_owned()));
    Ok(match value {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(value) => Value::Bool(value),
        JsonValue::Number(number) => {
            if let Some(value) = number.as_i64() {
                Value::I64(value)
            } else if let Some(value) = number.as_u64() {
                Value::U64(value)
            } else {
                Value::F64(number.as_f64().unwrap_or(f64::NAN))
            }
        }
        JsonValue::String(text) => Value::Text(text.into()),
        other => Value::Json(other),
    })
}

fn run(cli: Cli) -> CliResult<()> {
    let global = cli.global;
    let Some(command) = cli.command else {
        if output::stdout_is_terminal() && std::io::IsTerminal::is_terminal(&std::io::stdin()) {
            return shell::run(&Context::resolve(&global)?);
        }
        return run_sql(
            &Context::resolve(&global)?,
            &SqlArgs {
                statements: Vec::new(),
                files: vec![PathBuf::from("-")],
                parameters: Vec::new(),
                continue_on_error: false,
                single_transaction: false,
                timing: false,
            },
        );
    };
    match command {
        Command::Completions { shell } => {
            clap_complete::generate(shell, &mut Cli::command(), "spyd", &mut std::io::stdout());
            Ok(())
        }
        Command::Config(command) => config_command(&global, command),
        Command::Sql(args) => run_sql(&Context::resolve(&global)?, &args),
        Command::Shell => shell::run(&Context::resolve(&global)?),
        Command::Health => {
            let context = Context::resolve(&global)?;
            let value = match (&context.http_url, &context.target) {
                (Some(_), _) => context
                    .http()?
                    .call("GET", "/v1/health", None)?
                    .into_json()?,
                (None, Target::Grpc { url, tls }) => {
                    connection::grpc_health(url, *tls, &context.tls, context.timeout)?
                }
                (None, _) => {
                    context
                        .session()?
                        .execute("system | stats wal", &[], &Interrupt::default())?;
                    json!({ "status": "ok", "target": context.target.describe() })
                }
            };
            context.print_json(&value)
        }
        Command::Whoami => {
            let context = Context::resolve(&global)?;
            let mut value = context
                .http()?
                .call("GET", "/v1/session", None)?
                .into_json()?;
            if let JsonValue::Object(object) = &mut value {
                object.insert("target".to_owned(), json!(context.target.describe()));
                object.insert("profile".to_owned(), json!(context.profile_name));
            }
            context.print_json(&value)
        }
        Command::Login { password_env } => login(&global, password_env),
        Command::Logout => {
            let context = Context::resolve(&global)?;
            if let Ok(endpoint) = context.http() {
                let _ = endpoint.call("POST", "/v1/auth/logout", None);
            }
            let removed = CachedSession::remove(context.profile_name.as_deref());
            if !context.quiet {
                println!(
                    "{}",
                    if removed {
                        "logged out"
                    } else {
                        "no cached session"
                    }
                );
            }
            Ok(())
        }
        Command::Db(api::DatabaseCommand::Drop { name, yes }) => {
            if !yes
                && !confirm(&format!(
                    "Drop database `{name}` and its files? This cannot be undone"
                ))?
            {
                return Err(CliError::Usage("not confirmed".to_owned()));
            }
            api_call(&global, api::DatabaseCommand::Drop { name, yes }.call()?)
        }
        Command::Db(command) => api_call(&global, command.call()?),
        Command::Catalog { name } => {
            let context = Context::resolve(&global)?;
            let catalog = context
                .http()?
                .call("GET", "/v1/catalog", None)?
                .into_json()?;
            let shown = match name {
                Some(name) => describe(&catalog, &name)?,
                None => catalog,
            };
            context.print_json(&shown)
        }
        Command::Stats => api_call(&global, api_get("/v1/stats")),
        Command::Query(QueryCommand::Active) => {
            let context = Context::resolve(&global)?;
            let result = context.session()?.execute(
                "system | queries active",
                &[],
                &Interrupt::default(),
            )?;
            output::emit(&context.printer.result(&result), context.page)
        }
        Command::Query(QueryCommand::Cancel { query_id }) => api_call(
            &global,
            api::Call {
                method: "POST",
                path: format!("/v1/cancel/{query_id}"),
                body: None,
            },
        ),
        Command::Search(args) => api_call(&global, args.call()?),
        Command::Suggest(args) => api_call(&global, args.call()?),
        Command::Export(args) => export(&Context::resolve(&global)?, &args),
        Command::Backup(command) => api_call(&global, command.call()?),
        Command::Audit(AuditCommand::Verify) => {
            api_call(&global, api_get("/v1/admin/audit/verify"))
        }
        Command::Keys(command) => api_call(&global, command.call()?),
        Command::Cluster(command) => api_call(&global, command.call()?),
        Command::Replication(command) => api_call(&global, command.call()?),
        Command::Alerts(command) => api_call(&global, command.call()?),
        Command::Slo(command) => api_call(&global, command.call()?),
        Command::Apm(command) => api_call(&global, command.call()?),
        Command::Otlp(command) => {
            let context = Context::resolve(&global)?;
            let (path, file) = command.target();
            let payload = if file.file.as_os_str() == "-" {
                let mut bytes = Vec::new();
                std::io::Read::read_to_end(&mut std::io::stdin(), &mut bytes)?;
                bytes
            } else {
                std::fs::read(&file.file)
                    .map_err(|error| CliError::Usage(format!("{}: {error}", file.file.display())))?
            };
            let content_type = if file.protobuf {
                "application/x-protobuf"
            } else {
                "application/json"
            };
            let value = context
                .http()?
                .raw("POST", path, Some(content_type), &payload)?
                .into_json()?;
            context.print_json(&value)
        }
        Command::Api(call) => api_call(&global, call.call()?),
    }
}

fn api_get(path: &str) -> api::Call {
    api::Call {
        method: "GET",
        path: path.to_owned(),
        body: None,
    }
}

fn api_call(global: &Global, call: api::Call) -> CliResult<()> {
    let context = Context::resolve(global)?;
    let value = call.send(&context.http()?)?;
    context.print_json(&value)
}

fn confirm(question: &str) -> CliResult<bool> {
    if !std::io::IsTerminal::is_terminal(&std::io::stdin()) {
        return Ok(false);
    }
    eprint!("{question} [y/N] ");
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer)?;
    Ok(matches!(answer.trim(), "y" | "Y" | "yes" | "YES"))
}

/// One object of the catalog by name: a collection, view, role, or any
/// named entry.
fn describe(catalog: &JsonValue, name: &str) -> CliResult<JsonValue> {
    if let JsonValue::Object(sections) = catalog {
        for (section, entries) in sections {
            if let Some(items) = entries.as_array() {
                for item in items {
                    if item["name"].as_str() == Some(name) {
                        let mut found = item.clone();
                        if let JsonValue::Object(object) = &mut found {
                            object.insert("kind".to_owned(), json!(section.trim_end_matches('s')));
                        }
                        return Ok(found);
                    }
                }
            }
        }
    }
    Err(CliError::NotFound(format!(
        "nothing named `{name}` in the catalog"
    )))
}

fn read_statements(args: &SqlArgs) -> CliResult<Vec<String>> {
    let mut statements = Vec::new();
    for text in &args.statements {
        statements.extend(statements::split(text));
    }
    for file in &args.files {
        let text = if file.as_os_str() == "-" {
            let mut text = String::new();
            std::io::Read::read_to_string(&mut std::io::stdin(), &mut text)?;
            text
        } else {
            std::fs::read_to_string(file)
                .map_err(|error| CliError::Usage(format!("{}: {error}", file.display())))?
        };
        statements.extend(statements::split(&text));
    }
    if statements.is_empty() {
        return Err(CliError::Usage(
            "no statement: pass one, or --file".to_owned(),
        ));
    }
    Ok(statements)
}

fn run_sql(context: &Context, args: &SqlArgs) -> CliResult<()> {
    let statements = read_statements(args)?;
    let parameters: Vec<Value> = args
        .parameters
        .iter()
        .map(|text| parse_parameter(text))
        .collect::<CliResult<_>>()?;
    let mut session = context.session()?;
    let interrupt = shell::install_interrupt();
    if args.single_transaction {
        session.transaction(crate::TransactionAction::Begin)?;
    }
    let mut failure = None;
    for statement in &statements {
        interrupt.clear();
        let started = std::time::Instant::now();
        match session.execute(statement, &parameters, &interrupt) {
            Ok(result) => {
                output::emit(&context.printer.result(&result), context.page)?;
                if args.timing && !context.quiet {
                    eprintln!("Time: {:.3} ms", started.elapsed().as_secs_f64() * 1000.0);
                }
            }
            Err(error) => {
                eprintln!("spyd: {error}");
                if args.single_transaction {
                    let _ = session.transaction(crate::TransactionAction::Rollback);
                    return Err(error);
                }
                if !args.continue_on_error {
                    return Err(error);
                }
                failure = Some(error);
            }
        }
    }
    if args.single_transaction {
        session.transaction(crate::TransactionAction::Commit)?;
    }
    match failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn export(context: &Context, args: &ExportArgs) -> CliResult<()> {
    let mut session = context.session()?;
    let result = session.execute(&args.query, &[], &Interrupt::default())?;
    let format = match args.format.as_deref() {
        Some(name) => name.to_owned(),
        None => args
            .to
            .extension()
            .and_then(|extension| extension.to_str())
            .map(|extension| if extension == "gz" { "csv" } else { extension })
            .unwrap_or("csv")
            .to_owned(),
    };
    let printer = Printer {
        format: match format.as_str() {
            "csv" => Format::Csv,
            "json" => Format::Json,
            "ndjson" | "jsonl" => Format::Ndjson,
            "tsv" => Format::Tsv,
            other => {
                return Err(CliError::Usage(format!(
                    "`{other}` is not csv, json, ndjson, or tsv"
                )));
            }
        },
        null: String::new(),
        header: true,
        footer: false,
    };
    if args.to.exists() && !args.overwrite {
        return Err(CliError::Usage(format!(
            "{} exists; pass --overwrite",
            args.to.display()
        )));
    }
    let text = printer.result(&result);
    let file = std::fs::File::create(&args.to)?;
    if args.gzip {
        let mut encoder = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        std::io::Write::write_all(&mut encoder, text.as_bytes())?;
        encoder.finish()?;
    } else {
        let mut file = file;
        std::io::Write::write_all(&mut file, text.as_bytes())?;
        file.sync_all()?;
    }
    if !context.quiet {
        eprintln!(
            "exported {} rows to {}",
            result.rows.len(),
            args.to.display()
        );
    }
    Ok(())
}

fn login(global: &Global, password_env: Option<String>) -> CliResult<()> {
    let config = ConfigFile::load()?;
    let (profile_name, profile) = config.select(global.profile.as_deref())?;
    let user = global
        .user
        .clone()
        .or_else(|| profile.user.clone())
        .ok_or_else(|| CliError::Usage("`spyd login` needs --user".to_owned()))?;
    let password = match password_env.or_else(|| profile.password_env.clone()) {
        Some(variable) => std::env::var(&variable).map_err(|_| {
            CliError::Usage(format!("the environment variable `{variable}` is not set"))
        })?,
        None => prompt_password(&user)?,
    };
    let mut anonymous = global.clone();
    anonymous.token = None;
    anonymous.auth = Some(AuthMode::Token);
    let mut context = Context::from_parts(
        &Global {
            auth: None,
            ..anonymous
        },
        profile_name.clone(),
        &Profile {
            token_env: None,
            auth: None,
            ..profile.clone()
        },
    )?;
    context.credential = Credential::None;
    let endpoint = context.http()?;
    let answer = endpoint
        .call(
            "POST",
            "/v1/auth/login",
            Some(&json!({ "username": user, "password": password })),
        )?
        .into_json()?;
    let token = answer["token"]
        .as_str()
        .ok_or_else(|| CliError::Other("the login answer has no token".to_owned()))?
        .to_owned();
    let roles = answer["roles"]
        .as_array()
        .map(|roles| {
            roles
                .iter()
                .filter_map(|role| role.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let lifetime = answer["expires_in"].as_u64().unwrap_or(3_600);
    let path = CachedSession::store(
        profile_name.as_deref(),
        token,
        user.clone(),
        roles,
        lifetime,
    )?;
    if !global.quiet {
        eprintln!(
            "logged in as {user}; session cached in {} for {lifetime}s",
            path.display()
        );
    }
    Ok(())
}

fn config_command(global: &Global, command: ConfigCommand) -> CliResult<()> {
    let mut config = ConfigFile::load()?;
    match command {
        ConfigCommand::Path => println!("{}", profile::config_path().display()),
        ConfigCommand::List => {
            for name in config.profiles.keys() {
                let marker = if config.current.as_deref() == Some(name.as_str()) {
                    "*"
                } else {
                    " "
                };
                println!("{marker} {name}");
            }
        }
        ConfigCommand::Show { name } => {
            let (_, profile) = config.select(name.as_deref())?;
            print!(
                "{}",
                toml::to_string_pretty(&profile)
                    .map_err(|error| CliError::Other(error.to_string()))?
            );
        }
        ConfigCommand::Use { name } => {
            if !config.profiles.contains_key(&name) {
                return Err(CliError::NotFound(format!("there is no profile `{name}`")));
            }
            config.current = Some(name);
            config.save()?;
        }
        ConfigCommand::Delete { name } => {
            if config.profiles.remove(&name).is_none() {
                return Err(CliError::NotFound(format!("there is no profile `{name}`")));
            }
            if config.current.as_deref() == Some(name.as_str()) {
                config.current = None;
            }
            config.save()?;
        }
        ConfigCommand::Set { name } => {
            if global.token.is_some() {
                return Err(CliError::Usage(
                    "a profile never stores a token; set `token_env` in the file instead"
                        .to_owned(),
                ));
            }
            let entry = config.profiles.entry(name.clone()).or_default();
            if let Some(url) = &global.url {
                Target::parse(url)?;
                entry.url = Some(url.clone());
            }
            entry.http = global.http.clone().or(entry.http.take());
            entry.database = global.database.clone().or(entry.database.take());
            entry.user = global.user.clone().or(entry.user.take());
            entry.ca = global.ca.clone().or(entry.ca.take());
            entry.server_name = global.server_name.clone().or(entry.server_name.take());
            entry.cert = global.cert.clone().or(entry.cert.take());
            entry.key = global.key.clone().or(entry.key.take());
            entry.timeout_secs = global.timeout.or(entry.timeout_secs);
            if let Some(auth) = global.auth {
                entry.auth = Some(format!("{auth:?}").to_lowercase());
            }
            if let Some(format) = global.output {
                entry.output = Some(format!("{format:?}").to_lowercase());
            }
            if config.current.is_none() {
                config.current = Some(name);
            }
            let path = config.save()?;
            if !global.quiet {
                eprintln!("saved {}", path.display());
            }
        }
    }
    Ok(())
}
