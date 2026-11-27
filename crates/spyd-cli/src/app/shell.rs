//! The interactive shell.
//!
//! Line editing and persistent history (rustyline), completion of keywords,
//! meta-commands, and catalog names, statements that continue over lines
//! until they are complete, `\` meta-commands in the style of `psql`, table,
//! expanded, and structured output with a pager, `\timing`, and Ctrl-C that
//! cancels the running statement on targets that can (HTTP, gRPC).

use std::borrow::Cow;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Instant;

use rustyline::completion::{Completer, Pair};
use rustyline::error::ReadlineError;
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::history::DefaultHistory;
use rustyline::validate::{ValidationContext, ValidationResult, Validator};
use rustyline::{Config, Context as LineContext, Editor, Helper};
use serde_json::Value as JsonValue;

use super::Context;
use super::connection::{Interrupt, Session};
use super::error::{CliError, CliResult};
use super::output::{self, Format};
use super::profile::state_dir;
use super::statements;

const KEYWORDS: &[&str] = &[
    "agg",
    "and",
    "as",
    "asc",
    "audit",
    "begin",
    "between",
    "by",
    "call",
    "case",
    "check",
    "collection",
    "commit",
    "consistency",
    "create",
    "cross_join",
    "cursor",
    "default",
    "delete",
    "desc",
    "distinct",
    "drop",
    "else",
    "encrypted",
    "end",
    "every",
    "exists",
    "explain",
    "export",
    "false",
    "fetch",
    "for",
    "from",
    "function",
    "get",
    "grant",
    "group",
    "if",
    "in",
    "index",
    "insert",
    "into",
    "is",
    "join",
    "language",
    "left_join",
    "like",
    "limit",
    "maintain",
    "materialized",
    "merge",
    "not",
    "not_null",
    "null",
    "offset",
    "on",
    "or",
    "order",
    "over",
    "partition",
    "pick",
    "pipeline",
    "policy",
    "primary",
    "procedure",
    "refresh",
    "reindex",
    "return",
    "returns",
    "revoke",
    "role",
    "rollback",
    "savepoint",
    "schema",
    "search",
    "select",
    "sequence",
    "set",
    "skip",
    "sort",
    "stats",
    "stream",
    "suggest",
    "system",
    "table",
    "take",
    "then",
    "transaction",
    "transform",
    "trigger",
    "true",
    "truncate",
    "type",
    "unique",
    "update",
    "upsert",
    "using",
    "values",
    "view",
    "when",
    "where",
    "window",
    "with",
];

const META: &[(&str, &str)] = &[
    ("\\q", "quit"),
    ("\\?", "this help"),
    ("\\conninfo", "the connection"),
    ("\\c NAME", "use database NAME"),
    ("\\l", "list databases"),
    ("\\dt", "list collections"),
    ("\\dv", "list views"),
    ("\\di", "list indexes"),
    ("\\du", "list roles"),
    ("\\ds", "list streams, pipelines, transforms, and jobs"),
    ("\\d NAME", "describe a collection, view, or role"),
    ("\\x [on|off]", "expanded output"),
    (
        "\\format FORMAT",
        "table, expanded, json, ndjson, csv, tsv, yaml",
    ),
    ("\\timing [on|off]", "print execution times"),
    (
        "\\o [FILE]",
        "send results to FILE (no FILE: back to the screen)",
    ),
    ("\\i FILE", "run the statements in FILE"),
    (
        "\\begin, \\commit, \\rollback",
        "an explicit transaction (SpydWire)",
    ),
    ("\\refresh", "reload names for completion"),
    ("\\history", "where the history is kept"),
];

static INTERRUPT: OnceLock<Interrupt> = OnceLock::new();

extern "C" fn on_interrupt(_signal: libc::c_int) {
    if let Some(interrupt) = INTERRUPT.get() {
        interrupt.set();
    }
}

/// Route Ctrl-C (SIGINT) to an [`Interrupt`] instead of ending the process.
pub fn install_interrupt() -> Interrupt {
    let interrupt = INTERRUPT.get_or_init(Interrupt::default).clone();
    // SAFETY: the handler only stores to an atomic flag.
    unsafe {
        libc::signal(
            libc::SIGINT,
            on_interrupt as *const () as libc::sighandler_t,
        );
    }
    interrupt
}

struct ShellHelper {
    names: Vec<String>,
}

impl Completer for ShellHelper {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        position: usize,
        _context: &LineContext<'_>,
    ) -> rustyline::Result<(usize, Vec<Pair>)> {
        let before = &line[..position];
        let start = before
            .rfind(|c: char| !(c.is_alphanumeric() || c == '_' || c == '\\' || c == '.'))
            .map_or(0, |at| at + 1);
        let word = &before[start..];
        if word.is_empty() {
            return Ok((start, Vec::new()));
        }
        let lower = word.to_ascii_lowercase();
        let mut candidates: Vec<Pair> = Vec::new();
        if word.starts_with('\\') {
            for (command, _) in META {
                let name = command
                    .split_whitespace()
                    .next()
                    .unwrap_or(command)
                    .trim_end_matches(',');
                if name.starts_with(word) {
                    candidates.push(Pair {
                        display: (*command).to_owned(),
                        replacement: name.to_owned(),
                    });
                }
            }
        } else {
            for name in self
                .names
                .iter()
                .map(String::as_str)
                .chain(KEYWORDS.iter().copied())
            {
                if name.to_ascii_lowercase().starts_with(&lower)
                    && !candidates.iter().any(|pair| pair.replacement == name)
                {
                    candidates.push(Pair {
                        display: name.to_owned(),
                        replacement: name.to_owned(),
                    });
                }
            }
        }
        Ok((start, candidates))
    }
}

impl Hinter for ShellHelper {
    type Hint = String;
}

impl Highlighter for ShellHelper {
    fn highlight_prompt<'b, 's: 'b, 'p: 'b>(
        &'s self,
        prompt: &'p str,
        _default: bool,
    ) -> Cow<'b, str> {
        Cow::Borrowed(prompt)
    }
}

impl Validator for ShellHelper {
    fn validate(&self, context: &mut ValidationContext<'_>) -> rustyline::Result<ValidationResult> {
        let input = context.input().trim();
        if input.is_empty() || input.starts_with('\\') {
            return Ok(ValidationResult::Valid(None));
        }
        let scan = statements::scan(input);
        let complete = !scan.open
            && (scan.rest.is_empty() || !scan.rest.ends_with(['|', ',', '(', '{', '[', '\\']));
        Ok(if complete {
            ValidationResult::Valid(None)
        } else {
            ValidationResult::Incomplete
        })
    }
}

impl Helper for ShellHelper {}

struct State {
    timing: bool,
    output: Option<(PathBuf, std::fs::File)>,
    format: Format,
    database: Option<String>,
}

/// Run the shell against the context's target until `\q` or end of input.
pub fn run(context: &Context) -> CliResult<()> {
    let mut session = context.session()?;
    let interrupt = install_interrupt();
    let history = state_dir().join("history");
    let _ = std::fs::create_dir_all(history.parent().unwrap_or(&history));
    let config = Config::builder()
        .auto_add_history(false)
        .max_history_size(10_000)
        .map_err(readline)?
        .build();
    let mut editor: Editor<ShellHelper, DefaultHistory> =
        Editor::with_config(config).map_err(readline)?;
    editor.set_helper(Some(ShellHelper {
        names: catalog_names(context, session.as_mut(), context.database.as_deref()),
    }));
    let _ = editor.load_history(&history);
    let mut state = State {
        timing: false,
        output: None,
        format: context.printer.format,
        database: context.database.clone(),
    };
    if !context.quiet {
        eprintln!(
            "spyd {} connected to {}{}. Type \\? for help, \\q to quit.{}",
            env!("CARGO_PKG_VERSION"),
            context.target.describe(),
            state
                .database
                .as_deref()
                .map(|database| format!(" ({database})"))
                .unwrap_or_default(),
            if session.cancellable() {
                ""
            } else {
                " Ctrl-C cannot stop a running statement on this target."
            }
        );
    }
    loop {
        let prompt = format!("{}> ", state.database.as_deref().unwrap_or("spyd"));
        match editor.readline(&prompt) {
            Ok(line) => {
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                if !is_secret(line) {
                    let _ = editor.add_history_entry(line);
                }
                if line.starts_with('\\') {
                    match meta(context, &mut session, &mut state, &mut editor, line) {
                        Ok(true) => break,
                        Ok(false) => {}
                        Err(error) => eprintln!("error: {error}"),
                    }
                    continue;
                }
                for statement in statements::split(line) {
                    run_one(
                        context,
                        session.as_mut(),
                        &mut state,
                        &interrupt,
                        &statement,
                    );
                }
            }
            Err(ReadlineError::Interrupted) => continue,
            Err(ReadlineError::Eof) => break,
            Err(error) => return Err(readline(error)),
        }
    }
    let _ = editor.save_history(&history);
    restrict(&history);
    Ok(())
}

fn readline(error: impl std::fmt::Display) -> CliError {
    CliError::Other(format!("the line editor failed: {error}"))
}

/// A statement that carries a password or secret stays out of the history.
fn is_secret(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    ["password", "secret", "token", "identified by"]
        .iter()
        .any(|word| lower.contains(word))
}

fn restrict(path: &std::path::Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
}

fn printer(context: &Context, state: &State) -> output::Printer {
    output::Printer {
        format: state.format,
        ..context.printer.clone()
    }
}

fn emit(context: &Context, state: &mut State, text: &str) {
    match &mut state.output {
        Some((path, file)) => {
            if let Err(error) = std::io::Write::write_all(file, text.as_bytes()) {
                eprintln!("error: cannot write {}: {error}", path.display());
            }
        }
        None => {
            if let Err(error) = output::emit(text, context.page) {
                eprintln!("error: {error}");
            }
        }
    }
}

fn run_one(
    context: &Context,
    session: &mut dyn Session,
    state: &mut State,
    interrupt: &Interrupt,
    statement: &str,
) {
    interrupt.clear();
    let started = Instant::now();
    match session.execute(statement, &[], interrupt) {
        Ok(result) => {
            let text = printer(context, state).result(&result);
            emit(context, state, &text);
            if state.timing {
                eprintln!("Time: {:.3} ms", started.elapsed().as_secs_f64() * 1000.0);
            }
        }
        Err(CliError::Interrupted) => eprintln!("cancelled"),
        Err(error) => eprintln!("error: {error}"),
    }
}

fn toggle(argument: Option<&str>, current: bool) -> CliResult<bool> {
    match argument {
        None => Ok(!current),
        Some("on") => Ok(true),
        Some("off") => Ok(false),
        Some(other) => Err(CliError::Usage(format!("`{other}` is not on or off"))),
    }
}

/// The catalog, when the context reaches the HTTP API.
/// The catalog, read over the statement connection when the target can
/// (SpydWire, embedded), and from the HTTP API otherwise.
fn catalog(
    context: &Context,
    session: &mut dyn Session,
    database: Option<&str>,
) -> CliResult<JsonValue> {
    if let Some(document) = session.catalog() {
        return document;
    }
    let mut endpoint = context.http()?;
    endpoint.database = database.map(str::to_owned).or(endpoint.database);
    endpoint.call("GET", "/v1/catalog", None)?.into_json()
}

fn catalog_names(
    context: &Context,
    session: &mut dyn Session,
    database: Option<&str>,
) -> Vec<String> {
    let Ok(catalog) = catalog(context, session, database) else {
        return Vec::new();
    };
    let mut names = Vec::new();
    for section in ["collections", "views", "roles"] {
        for item in catalog[section].as_array().into_iter().flatten() {
            if let Some(name) = item["name"].as_str() {
                names.push(name.to_owned());
            }
            for field in item["fields"].as_array().into_iter().flatten() {
                if let Some(name) = field["name"].as_str() {
                    names.push(name.to_owned());
                }
            }
        }
    }
    for section in [
        "change_streams",
        "data_streams",
        "pipelines",
        "transforms",
        "stream_jobs",
    ] {
        for name in catalog[section]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(JsonValue::as_str)
        {
            names.push(name.to_owned());
        }
    }
    names.sort();
    names.dedup();
    names
}

fn list(context: &Context, state: &mut State, rows: Vec<JsonValue>) {
    let text = printer(context, state).json(&JsonValue::Array(rows));
    emit(context, state, &text);
}

fn meta(
    context: &Context,
    session: &mut Box<dyn Session>,
    state: &mut State,
    editor: &mut Editor<ShellHelper, DefaultHistory>,
    line: &str,
) -> CliResult<bool> {
    let mut words = line.splitn(2, char::is_whitespace);
    let command = words.next().unwrap_or_default();
    let argument = words.next().map(str::trim).filter(|text| !text.is_empty());
    match command {
        "\\q" | "\\quit" => return Ok(true),
        "\\?" | "\\help" => {
            let width = META.iter().map(|(name, _)| name.len()).max().unwrap_or(0);
            let text: String = META
                .iter()
                .map(|(name, help)| format!("  {name:<width$}  {help}\n"))
                .collect();
            eprint!("{text}");
        }
        "\\conninfo" => eprintln!(
            "target {}, database {}, profile {}, {}",
            context.target.describe(),
            state.database.as_deref().unwrap_or("(default)"),
            context.profile_name.as_deref().unwrap_or("(none)"),
            if session.cancellable() {
                "Ctrl-C cancels"
            } else {
                "Ctrl-C cannot cancel on this target"
            }
        ),
        "\\c" | "\\connect" => {
            let name =
                argument.ok_or_else(|| CliError::Usage("\\c needs a database".to_owned()))?;
            session.use_database(name)?;
            state.database = Some(name.to_owned());
            if let Some(helper) = editor.helper_mut() {
                helper.names = catalog_names(context, session.as_mut(), state.database.as_deref());
            }
        }
        "\\l" => {
            let value = context
                .http()?
                .call("GET", "/v1/admin/databases", None)?
                .into_json()?;
            let text = printer(context, state).json(&value);
            emit(context, state, &text);
        }
        "\\dt" | "\\dv" | "\\di" | "\\du" | "\\ds" => {
            let catalog = catalog(context, session.as_mut(), state.database.as_deref())?;
            let rows: Vec<JsonValue> = match command {
                "\\dt" => catalog["collections"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|item| {
                        serde_json::json!({
                            "schema": item["schema"],
                            "name": item["name"],
                            "fields": item["fields"].as_array().map_or(0, Vec::len),
                            "indexes": item["indexes"].as_array().map_or(0, Vec::len),
                            "schemaless": item["schemaless"],
                        })
                    })
                    .collect(),
                "\\dv" => catalog["views"].as_array().cloned().unwrap_or_default(),
                "\\du" => catalog["roles"].as_array().cloned().unwrap_or_default(),
                "\\di" => catalog["collections"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .flat_map(|item| {
                        let collection = item["name"].clone();
                        item["indexes"]
                            .as_array()
                            .cloned()
                            .unwrap_or_default()
                            .into_iter()
                            .map(move |mut index| {
                                if let JsonValue::Object(object) = &mut index {
                                    object.insert("collection".to_owned(), collection.clone());
                                }
                                index
                            })
                    })
                    .collect(),
                _ => ["change_streams", "data_streams", "pipelines", "transforms", "stream_jobs"]
                    .iter()
                    .flat_map(|section| {
                        catalog[*section]
                            .as_array()
                            .cloned()
                            .unwrap_or_default()
                            .into_iter()
                            .map(move |name| serde_json::json!({ "kind": section.trim_end_matches('s'), "name": name }))
                    })
                    .collect(),
            };
            list(context, state, rows);
        }
        "\\d" => {
            let name = argument.ok_or_else(|| {
                CliError::Usage("\\d needs a name; \\dt lists collections".to_owned())
            })?;
            let catalog = catalog(context, session.as_mut(), state.database.as_deref())?;
            let found = super::describe(&catalog, name)?;
            match found["fields"].as_array() {
                Some(fields) => {
                    list(context, state, fields.clone());
                    if let Some(indexes) = found["indexes"]
                        .as_array()
                        .filter(|indexes| !indexes.is_empty())
                    {
                        eprintln!("Indexes:");
                        list(context, state, indexes.clone());
                    }
                }
                None => {
                    let text = printer(context, state).json(&found);
                    emit(context, state, &text);
                }
            }
        }
        "\\x" => {
            let expanded = toggle(argument, state.format == Format::Expanded)?;
            state.format = if expanded {
                Format::Expanded
            } else {
                Format::Table
            };
            eprintln!(
                "Expanded display is {}.",
                if expanded { "on" } else { "off" }
            );
        }
        "\\format" | "\\pset" => {
            let name =
                argument.ok_or_else(|| CliError::Usage("\\format needs a format".to_owned()))?;
            let name = name.strip_prefix("format").map(str::trim).unwrap_or(name);
            state.format = Format::from_name(name)
                .ok_or_else(|| CliError::Usage(format!("`{name}` is not an output format")))?;
        }
        "\\timing" => {
            state.timing = toggle(argument, state.timing)?;
            eprintln!("Timing is {}.", if state.timing { "on" } else { "off" });
        }
        "\\o" | "\\out" => match argument {
            Some(path) => {
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)?;
                state.output = Some((PathBuf::from(path), file));
            }
            None => state.output = None,
        },
        "\\i" | "\\include" => {
            let path = argument.ok_or_else(|| CliError::Usage("\\i needs a file".to_owned()))?;
            let text = std::fs::read_to_string(path)
                .map_err(|error| CliError::Usage(format!("{path}: {error}")))?;
            let interrupt = install_interrupt();
            for statement in statements::split(&text) {
                run_one(context, session.as_mut(), state, &interrupt, &statement);
                if interrupt.is_set() {
                    break;
                }
            }
        }
        "\\begin" => session.transaction(crate::TransactionAction::Begin)?,
        "\\commit" => session.transaction(crate::TransactionAction::Commit)?,
        "\\rollback" => session.transaction(crate::TransactionAction::Rollback)?,
        "\\refresh" => {
            if let Some(helper) = editor.helper_mut() {
                helper.names = catalog_names(context, session.as_mut(), state.database.as_deref());
                eprintln!("{} names loaded.", helper.names.len());
            }
        }
        "\\history" => eprintln!("{}", state_dir().join("history").display()),
        other => {
            return Err(CliError::Usage(format!(
                "`{other}` is not a command; \\? lists them"
            )));
        }
    }
    Ok(false)
}
