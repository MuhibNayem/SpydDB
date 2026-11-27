//! The original flag-driven interface, kept so existing scripts keep working.
//!
//! `spyd-cli --query ...`, `--embedded --data ...`, `--dump`, `--export`, the
//! key-rotation flags, and `-i` behave exactly as before. The subcommand
//! interface (`spyd sql`, `spyd shell`, ...) supersedes it.
//!
//! Prefer `SPYD_TOKEN` over `--token`: process arguments are visible to other
//! users on the host. TLS verification requires both `--ca` and a server name
//! that appears in the certificate.

use std::path::PathBuf;
use std::process::ExitCode;

use crate::Client;
use crate::export::{self, ExportCompression, ExportFormat, ExportOptions};
use serde::{Deserialize, Serialize};
use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::Database;
use spyd_query::Limits;
use spyd_query::catalog::{
    Catalog, CollectionSchema, CompositeTypeSchema, IndexKind, PARTITION_FORMAT_HASH,
    PARTITION_FORMAT_LIST, PARTITION_FORMAT_RANGE, PolicySchema, ProcedureSchema,
    ProcedureSecurity, RoleSchema, TriggerEvent, TriggerLevel, TriggerSchema, TriggerTiming,
    ViewSchema,
};
use spyd_query::security::Session;
use spyd_storage::StorageEngine;

struct Options {
    address: String,
    token: Option<String>,
    ca: Option<PathBuf>,
    server_name: Option<String>,
    query: Option<String>,
    embedded: bool,
    interactive: bool,
    data: PathBuf,
    keyring: Option<PathBuf>,
    rotate_keyring: bool,
    retire_old_keys: bool,
    storage_key: Option<PathBuf>,
    old_storage_keys: Vec<PathBuf>,
    rotate_storage: bool,
    retire_storage_keys: bool,
    rebuild_to: Option<PathBuf>,
    dump: Option<PathBuf>,
    restore: Option<PathBuf>,
    dump_sql: Option<PathBuf>,
    restore_sql: Option<PathBuf>,
    export: Option<PathBuf>,
    export_format: Option<ExportFormat>,
    export_compression: Option<ExportCompression>,
    export_columns: Option<PathBuf>,
    export_header: bool,
    export_overwrite: bool,
}

/// Run the original interface with `args` (the program name first).
pub fn main_with(args: Vec<String>) -> ExitCode {
    match run(args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("spyd-cli: {error}");
            ExitCode::FAILURE
        }
    }
}

fn storage_config(options: &Options) -> SpydConfig {
    let mut configuration = SpydConfig::default();
    configuration.storage.data_dir = options.data.clone();
    configuration.storage.encryption_key_path = options.storage_key.clone();
    configuration.storage.encryption_old_key_paths = options.old_storage_keys.clone();
    configuration
}

#[derive(Serialize, Deserialize)]
struct Dump {
    format: u32,
    schemas: Vec<String>,
    #[serde(default)]
    roles: Vec<String>,
    #[serde(default)]
    types: Vec<String>,
    #[serde(default)]
    sequences: Vec<DumpSequence>,
    collections: Vec<DumpCollection>,
    #[serde(default)]
    triggers: Vec<String>,
    #[serde(default)]
    policies: Vec<String>,
    #[serde(default)]
    functions: Vec<String>,
    #[serde(default)]
    views: Vec<String>,
    #[serde(default)]
    procedures: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum DumpSequence {
    /// A sequence entry from a format-1 dump, which did not carry its value.
    Definition(String),
    State {
        schema: String,
        name: String,
        value: u64,
    },
}

#[derive(Serialize, Deserialize)]
struct DumpCollection {
    schema: String,
    name: String,
    definition: String,
    #[serde(default)]
    constraints: Vec<String>,
    #[serde(default)]
    parents: Vec<String>,
    fields: Vec<String>,
    rows: Vec<Vec<Value>>,
}

fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn source_name(schema: &str, name: &str) -> String {
    if schema == "public" {
        quote(name)
    } else {
        format!("{}.{}", quote(schema), quote(name))
    }
}

fn sql_value(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(value) => value.to_string(),
        Value::String(value) | Value::Text(value) => {
            format!("'{}'", value.replace('\'', "''"))
        }
        Value::Bytes(value) => format!(
            "'\\x{}'",
            value
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        ),
        other => other.to_string(),
    }
}

fn collection_definition(collection: &CollectionSchema) -> String {
    let mut items = Vec::new();
    for field in collection.live_fields() {
        let mut definition = format!("{}: {}", quote(&field.name), field.data_type);
        if collection.primary_key.contains(&field.id) {
            definition.push_str(" primary");
        }
        if !field.nullable {
            definition.push_str(" not_null");
        }
        if field.auto_increment {
            definition.push_str(" auto_increment");
        }
        if field.encrypted {
            definition.push_str(" encrypted");
        }
        if field.collation != spyd_query::collation::Collation::Binary {
            definition.push_str(&format!(" collation {}", field.collation.as_str()));
        }
        if let Some(default) = &field.default {
            definition.push_str(&format!(" default ({default})"));
        }
        for check in &field.checks {
            definition.push_str(&format!(" check ({check})"));
        }
        items.push(definition);
    }
    if collection.uses_column_store() {
        let fields = collection
            .live_fields()
            .map(|field| quote(&field.name))
            .collect::<Vec<_>>()
            .join(", ");
        items.push(format!("store column for ({fields})"));
    }
    for index in &collection.indexes {
        if index.id == spyd_query::catalog::PRIMARY_INDEX || index.building {
            continue;
        }
        let fields = index
            .fields
            .iter()
            .filter_map(|id| collection.field_by_id(*id))
            .map(|field| quote(&field.name))
            .collect::<Vec<_>>()
            .join(", ");
        let unique = if index.unique { "unique " } else { "" };
        let using = match index.kind {
            IndexKind::BTree => String::new(),
            kind => format!(" using {}", kind.as_str()),
        };
        items.push(format!(
            "{unique}index {} on ({fields}){using}",
            quote(&index.name)
        ));
    }
    if let Some(id) = collection.partition_by
        && let Some(field) = collection.field_by_id(id)
    {
        let field = quote(&field.name);
        match collection.partition_format {
            PARTITION_FORMAT_RANGE => {
                let bounds = collection
                    .partition_bounds
                    .iter()
                    .map(sql_value)
                    .collect::<Vec<_>>()
                    .join(", ");
                items.push(format!("partition by range ({field}) ({bounds})"));
            }
            PARTITION_FORMAT_LIST => {
                let values = collection
                    .partition_values
                    .iter()
                    .map(sql_value)
                    .collect::<Vec<_>>()
                    .join(", ");
                items.push(format!("partition by list ({field}) ({values})"));
            }
            PARTITION_FORMAT_HASH => items.push(format!("partition by ({field})")),
            _ => {}
        }
    }
    format!(
        "create collection {} {{ {} }}",
        source_name(&collection.schema, &collection.name),
        items.join(", ")
    )
}

fn constraint_definitions(collection: &CollectionSchema, catalog: &Catalog) -> Vec<String> {
    let mut definitions = Vec::new();
    for foreign in &collection.foreign_keys {
        let local = foreign
            .fields
            .iter()
            .filter_map(|id| collection.field_by_id(*id))
            .map(|field| quote(&field.name))
            .collect::<Vec<_>>()
            .join(", ");
        let parent = catalog
            .collection_in(&foreign.parent_schema, &foreign.parent)
            .expect("a foreign key names a collection that exists");
        let parent_fields = foreign
            .parent_fields
            .iter()
            .filter_map(|id| parent.field_by_id(*id))
            .map(|field| quote(&field.name))
            .collect::<Vec<_>>()
            .join(", ");
        definitions.push(format!(
            "alter collection {} {{ add foreign key {} ({local}) references {} ({parent_fields}) }}",
            source_name(&collection.schema, &collection.name),
            quote(&foreign.name),
            source_name(&foreign.parent_schema, &foreign.parent)
        ));
    }
    for exclusion in &collection.exclusion_constraints {
        let fields = exclusion
            .fields
            .iter()
            .filter_map(|id| collection.field_by_id(*id))
            .map(|field| format!("{} with =", quote(&field.name)))
            .collect::<Vec<_>>()
            .join(", ");
        definitions.push(format!(
            "alter collection {} {{ add exclude {} ({fields}) }}",
            source_name(&collection.schema, &collection.name),
            quote(&exclusion.name)
        ));
    }
    definitions
}

fn role_definition(role: &RoleSchema) -> String {
    let rules = role
        .rules
        .iter()
        .map(|rule| {
            let privileges = rule
                .privileges
                .iter()
                .map(|privilege| match rule.fields.get(privilege) {
                    Some(fields) if !fields.is_empty() => format!(
                        "{} ({})",
                        privilege,
                        fields
                            .iter()
                            .map(|field| quote(field))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                    _ => privilege.clone(),
                })
                .collect::<Vec<_>>()
                .join(", ");
            let objects = rule
                .objects
                .iter()
                .map(|object| {
                    if object == "*" {
                        "*".to_owned()
                    } else {
                        quote(object)
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "{} {privileges} on {}({objects})",
                if rule.grant { "grant" } else { "deny" },
                rule.object_kind
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("create role {} {{ {rules} }}", quote(&role.name))
}

fn view_definition(view: &ViewSchema) -> String {
    format!(
        "create {}view {} as {}",
        if view.materialized {
            "materialized "
        } else {
            ""
        },
        source_name(&view.schema, &view.name),
        view.source
    )
}

fn procedure_definition(procedure: &ProcedureSchema) -> String {
    let parameters = procedure
        .parameters
        .iter()
        .map(|parameter| format!("{}: {}", quote(&parameter.name), parameter.data_type))
        .collect::<Vec<_>>()
        .join(", ");
    let security = match procedure.security {
        ProcedureSecurity::Invoker => "invoker",
        ProcedureSecurity::Definer => "definer",
    };
    format!(
        "create procedure {} ({parameters}) security {security} as {}",
        source_name(&procedure.schema, &procedure.name),
        procedure.source
    )
}

fn type_definition(type_schema: &CompositeTypeSchema) -> String {
    let fields = type_schema
        .fields
        .iter()
        .map(|field| format!("{}: {}", quote(&field.name), field.data_type))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "create type {} as {{ {fields} }}",
        source_name(&type_schema.schema, &type_schema.name)
    )
}

fn trigger_definition(trigger: &TriggerSchema) -> String {
    let event = match trigger.event {
        TriggerEvent::Insert => "insert",
        TriggerEvent::Update => "update",
        TriggerEvent::Delete => "delete",
    };
    let timing = match trigger.timing {
        TriggerTiming::Before => "before",
        TriggerTiming::After => "after",
    };
    let level = match trigger.level {
        TriggerLevel::Statement => "",
        TriggerLevel::Row => " for each row",
    };
    format!(
        "create trigger {} {timing} {event} on {}{level} as {}",
        quote(&trigger.name),
        source_name(&trigger.collection_schema, &trigger.collection),
        trigger.source
    )
}

fn policy_definition(policy: &PolicySchema) -> String {
    let mut items = Vec::new();
    if let Some(filter) = &policy.filter {
        items.push(format!("filter: {filter}"));
    }
    if let Some(deny) = &policy.deny {
        items.push(format!("deny where {deny}"));
    }
    for mask in &policy.masks {
        let roles = if mask.roles.is_empty() {
            String::new()
        } else {
            format!(
                " for role({})",
                mask.roles
                    .iter()
                    .map(|role| format!("\"{}\"", role.replace('"', "\\\"")))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        items.push(format!(
            "mask {}: {}{roles}",
            quote(&mask.field),
            mask.expression
        ));
    }
    format!(
        "policy {} on {} {{ {} }}",
        quote(&policy.name),
        source_name(&policy.collection_schema, &policy.collection),
        items.join(", ")
    )
}

fn sequence_state(key: &str, value: u64) -> DumpSequence {
    let (schema, name) = key.split_once('\u{1}').unwrap_or(("public", key));
    DumpSequence::State {
        schema: schema.to_owned(),
        name: name.to_owned(),
        value,
    }
}

pub(crate) fn dump_database(database: &Database, path: &std::path::Path) -> Result<(), String> {
    let catalog = database.catalog();
    let schemas = catalog
        .schemas()
        .filter(|schema| *schema != "public")
        .map(str::to_owned)
        .collect();
    let mut collections = Vec::new();
    for collection in catalog.collections() {
        let fields: Vec<String> = collection
            .live_fields()
            .map(|field| field.name.clone())
            .collect();
        let result = database
            .execute(&source_name(&collection.schema, &collection.name))
            .map_err(|error| error.to_string())?;
        let positions = fields
            .iter()
            .map(|field| {
                result
                    .columns
                    .iter()
                    .position(|column| column.name == *field)
                    .ok_or_else(|| format!("the dump lost the field `{field}`"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let rows = result
            .rows
            .iter()
            .map(|row| {
                positions
                    .iter()
                    .map(|position| row[*position].clone())
                    .collect()
            })
            .collect();
        collections.push(DumpCollection {
            schema: collection.schema.clone(),
            name: collection.name.clone(),
            definition: collection_definition(collection),
            constraints: constraint_definitions(collection, &catalog),
            parents: collection
                .foreign_keys
                .iter()
                .map(|foreign| source_name(&foreign.parent_schema, &foreign.parent))
                .collect(),
            fields,
            rows,
        });
    }
    let security = catalog.security();
    let mut roles: Vec<&RoleSchema> = security.roles.values().collect();
    roles.sort_by(|left, right| left.name.cmp(&right.name));
    let mut types: Vec<&CompositeTypeSchema> = catalog.composite_types().collect();
    types.sort_by(|left, right| (&left.schema, &left.name).cmp(&(&right.schema, &right.name)));
    let sequences: Vec<DumpSequence> = security
        .sequences
        .iter()
        .map(|(key, value)| sequence_state(key, *value))
        .collect();
    let mut triggers: Vec<&TriggerSchema> = security.triggers.values().collect();
    triggers.sort_by(|left, right| (&left.schema, &left.name).cmp(&(&right.schema, &right.name)));
    let mut policies: Vec<&PolicySchema> = security.policies.values().collect();
    policies.sort_by(|left, right| left.name.cmp(&right.name));
    let mut views: Vec<&ViewSchema> = security.views.values().collect();
    views.sort_by(|left, right| (&left.schema, &left.name).cmp(&(&right.schema, &right.name)));
    let mut functions = security.functions.values().collect::<Vec<_>>();
    functions.sort_by(|left, right| (&left.schema, &left.name).cmp(&(&right.schema, &right.name)));
    let mut procedures: Vec<&ProcedureSchema> = security.procedures.values().collect();
    procedures.sort_by(|left, right| (&left.schema, &left.name).cmp(&(&right.schema, &right.name)));
    let dump = Dump {
        format: 2,
        schemas,
        roles: roles.into_iter().map(role_definition).collect(),
        types: types.into_iter().map(type_definition).collect(),
        sequences,
        collections,
        triggers: triggers.into_iter().map(trigger_definition).collect(),
        policies: policies.into_iter().map(policy_definition).collect(),
        functions: functions
            .into_iter()
            .map(|function| {
                format!(
                    "create function {} as {}",
                    source_name(&function.schema, &function.name),
                    function.source
                )
            })
            .collect(),
        views: views.into_iter().map(view_definition).collect(),
        procedures: procedures.into_iter().map(procedure_definition).collect(),
    };
    let bytes = serde_json::to_vec_pretty(&dump).map_err(|error| error.to_string())?;
    std::fs::write(path, bytes).map_err(|error| format!("the dump cannot be written: {error}"))
}

fn ordered_collections(dump: &Dump) -> Vec<&DumpCollection> {
    let names: Vec<String> = dump
        .collections
        .iter()
        .map(|collection| source_name(&collection.schema, &collection.name))
        .collect();
    let mut remaining: Vec<&DumpCollection> = dump.collections.iter().collect();
    let mut ordered = Vec::with_capacity(remaining.len());
    let mut created = Vec::new();
    while !remaining.is_empty() {
        let before = remaining.len();
        let mut position = 0;
        while position < remaining.len() {
            let collection = remaining[position];
            let ready = collection
                .parents
                .iter()
                .all(|parent| !names.contains(parent) || created.iter().any(|name| name == parent));
            if ready {
                created.push(source_name(&collection.schema, &collection.name));
                ordered.push(remaining.remove(position));
            } else {
                position += 1;
            }
        }
        if remaining.len() == before {
            ordered.append(&mut remaining);
        }
    }
    ordered
}

pub(crate) fn restore_database(database: &Database, path: &std::path::Path) -> Result<(), String> {
    let bytes = std::fs::read(path).map_err(|error| format!("the dump cannot be read: {error}"))?;
    let dump: Dump = serde_json::from_slice(&bytes)
        .map_err(|error| format!("the dump is not valid JSON: {error}"))?;
    if !(1..=2).contains(&dump.format) {
        return Err(format!("the dump format {} is not supported", dump.format));
    }
    for schema in &dump.schemas {
        database
            .execute(&format!("create schema {}", quote(schema)))
            .map_err(|error| error.to_string())?;
    }
    for type_definition in &dump.types {
        database
            .execute(type_definition)
            .map_err(|error| error.to_string())?;
    }
    for sequence in &dump.sequences {
        match sequence {
            DumpSequence::Definition(definition) => {
                database
                    .execute(definition)
                    .map_err(|error| error.to_string())?;
            }
            DumpSequence::State {
                schema,
                name,
                value,
            } => {
                database
                    .execute(&format!("create sequence {}", source_name(schema, name)))
                    .map_err(|error| error.to_string())?;
                database
                    .restore_sequence_value(schema, name, *value)
                    .map_err(|error| error.to_string())?;
            }
        }
    }
    for collection in &dump.collections {
        database
            .execute(&collection.definition)
            .map_err(|error| error.to_string())?;
    }
    for collection in &dump.collections {
        for constraint in &collection.constraints {
            database
                .execute(constraint)
                .map_err(|error| error.to_string())?;
        }
    }
    for role in &dump.roles {
        database.execute(role).map_err(|error| error.to_string())?;
    }
    for trigger in &dump.triggers {
        database
            .execute(trigger)
            .map_err(|error| error.to_string())?;
    }
    for policy in &dump.policies {
        database
            .execute(policy)
            .map_err(|error| error.to_string())?;
    }
    for collection in ordered_collections(&dump) {
        let placeholders = collection
            .fields
            .iter()
            .enumerate()
            .map(|(index, field)| format!("{}: ${}", quote(field), index + 1))
            .collect::<Vec<_>>()
            .join(", ");
        let insert = format!(
            "{} | insert {{ {placeholders} }}",
            source_name(&collection.schema, &collection.name)
        );
        for row in &collection.rows {
            if row.len() != collection.fields.len() {
                return Err(format!(
                    "collection `{}` has a row with the wrong number of fields",
                    collection.name
                ));
            }
            database
                .execute_with(&insert, row)
                .map_err(|error| error.to_string())?;
        }
    }
    for function in &dump.functions {
        database
            .execute(function)
            .map_err(|error| error.to_string())?;
    }
    for view in &dump.views {
        database.execute(view).map_err(|error| error.to_string())?;
    }
    for procedure in &dump.procedures {
        database
            .execute(procedure)
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn run(args: Vec<String>) -> Result<(), String> {
    let options = options(args)?;
    if options.export.is_some() || options.export_columns.is_some() {
        // Every other mode returns early, so a combination would silently run
        // the other mode and drop the export. Refuse instead.
        let other = options.dump.is_some()
            || options.restore.is_some()
            || options.dump_sql.is_some()
            || options.restore_sql.is_some()
            || options.rebuild_to.is_some()
            || options.rotate_storage
            || options.retire_storage_keys
            || options.rotate_keyring
            || options.retire_old_keys
            || options.interactive;
        if other {
            return Err("--export cannot be combined with another mode".to_owned());
        }
    }
    if options.dump.is_some() || options.restore.is_some() {
        if !options.embedded {
            return Err("dump and restore need --embedded".to_owned());
        }
        if options.dump.is_some() && options.restore.is_some() {
            return Err("--dump and --restore cannot be used together".to_owned());
        }
        let database =
            Database::open(&storage_config(&options)).map_err(|error| error.to_string())?;
        if let Some(path) = &options.dump {
            dump_database(&database, path)?;
            println!("dump written: {}", path.display());
            return Ok(());
        }
        let path = options.restore.as_ref().expect("restore was checked");
        restore_database(&database, path)?;
        println!("restore complete: {}", path.display());
        return Ok(());
    }
    if options.dump_sql.is_some() || options.restore_sql.is_some() {
        if !options.embedded {
            return Err("SQL dump and restore need --embedded".to_owned());
        }
        if options.dump_sql.is_some() && options.restore_sql.is_some() {
            return Err("--dump-sql and --restore-sql cannot be used together".to_owned());
        }
        if options.dump.is_some() || options.restore.is_some() {
            return Err("a SQL dump cannot be combined with the native dump mode".to_owned());
        }
        let database =
            Database::open(&storage_config(&options)).map_err(|error| error.to_string())?;
        if let Some(path) = &options.dump_sql {
            crate::sql_dump::dump_sql(&database, path)?;
            println!("SQL dump written: {}", path.display());
            return Ok(());
        }
        let path = options
            .restore_sql
            .as_ref()
            .expect("restore-sql was checked");
        crate::sql_dump::restore_sql(&database, path)?;
        println!("SQL restore complete: {}", path.display());
        return Ok(());
    }
    if options.export.is_some() || options.export_columns.is_some() {
        if !options.embedded {
            return Err(
                "bulk export needs --embedded: one SpydWire response carries a whole result in \
                 one frame, so a remote export cannot stream and would be bounded by memory. \
                 Run spyd-cli against the data directory, or use pgwire `COPY ... TO STDOUT` \
                 for a server-side export"
                    .to_owned(),
            );
        }
        if options.interactive {
            return Err("--export cannot be combined with --interactive".to_owned());
        }
        let Some(path) = options.export.as_ref() else {
            return Err("--export-columns needs --export".to_owned());
        };
        let source = statement(&options)?;
        if source.trim().is_empty() {
            return Err("--export needs --query to name the rows to export".to_owned());
        }
        let format = options
            .export_format
            .unwrap_or_else(|| ExportFormat::from_path(path).unwrap_or(ExportFormat::Csv));
        let compression = options.export_compression.unwrap_or_else(|| {
            if has_extension(path, "gz") {
                ExportCompression::Gzip
            } else {
                ExportCompression::None
            }
        });
        let export_options = ExportOptions {
            format,
            compression,
            header: options.export_header,
            overwrite: options.export_overwrite,
        };
        // An export streams its rows, so the row ceiling that bounds a
        // materialized result would only truncate a legitimate large export.
        let limits = Limits {
            max_result_rows: usize::MAX,
            ..Limits::default()
        };
        let database = Database::open_with(&storage_config(&options), limits)
            .map_err(|error| error.to_string())?;
        let summary = export::export_query(
            &database,
            &Session::system(),
            &source,
            path,
            &export_options,
        )
        .map_err(|error| error.to_string())?;
        if let Some(columns_path) = &options.export_columns {
            export::write_columns(columns_path, &summary.columns, options.export_overwrite)
                .map_err(|error| error.to_string())?;
            println!("column description written: {}", columns_path.display());
        }
        println!("{}", summary.describe(path));
        return Ok(());
    }
    if let Some(destination) = &options.rebuild_to {
        if !options.embedded {
            return Err("storage maintenance needs --embedded".to_owned());
        }
        let source_config = storage_config(&options);
        let mut destination_config = source_config.clone();
        destination_config.storage.data_dir = destination.clone();
        destination_config.storage.encryption_old_key_paths.clear();
        destination_config.storage.read_only = false;
        destination_config.wal.wal_dir = None;
        let source = StorageEngine::open(&source_config).map_err(|error| error.to_string())?;
        let copied = source
            .rebuild_into(destination, &destination_config)
            .map_err(|error| error.to_string())?;
        for name in ["audit.log", "backup.json"] {
            let from = options.data.join(name);
            if from.is_file() {
                std::fs::copy(&from, destination.join(name))
                    .map_err(|error| format!("cannot copy {}: {error}", from.display()))?;
            }
        }
        println!("copied keys: {copied}");
        return Ok(());
    }
    if options.rotate_storage || options.retire_storage_keys {
        if !options.embedded {
            return Err("storage maintenance needs --embedded".to_owned());
        }
        let mut engine =
            StorageEngine::open(&storage_config(&options)).map_err(|error| error.to_string())?;
        if options.rotate_storage {
            let key = options
                .storage_key
                .as_ref()
                .ok_or_else(|| "--storage-key is required for --rotate-storage".to_owned())?;
            let pages = engine
                .rotate_storage_key_from_file(key)
                .map_err(|error| error.to_string())?;
            println!("re-encrypted pages: {pages}");

            engine.close().map_err(|error| error.to_string())?;
            engine
                .purge_closed_wal()
                .map_err(|error| error.to_string())?;
            drop(engine);

            let mut reopened = StorageEngine::open(&storage_config(&options))
                .map_err(|error| error.to_string())?;
            if options.retire_storage_keys {
                let retired = reopened
                    .retire_old_storage_keys()
                    .map_err(|error| error.to_string())?;
                println!("retired storage keys: {retired}");
            }
            reopened.close().map_err(|error| error.to_string())?;
            return Ok(());
        }
        if options.retire_storage_keys {
            let retired = engine
                .retire_old_storage_keys()
                .map_err(|error| error.to_string())?;
            println!("retired storage keys: {retired}");
        }
        engine.close().map_err(|error| error.to_string())?;
        return Ok(());
    }
    if options.rotate_keyring || options.retire_old_keys {
        if !options.embedded {
            return Err("key operations need --embedded".to_owned());
        }
        let keyring = options
            .keyring
            .ok_or_else(|| "--keyring is required for key operations".to_owned())?;
        let mut configuration = SpydConfig::default();
        configuration.storage.data_dir = options.data;
        configuration.storage.encryption_key_path = options.storage_key;
        configuration.storage.encryption_old_key_paths = options.old_storage_keys;
        configuration.security.column_encryption_enabled = true;
        configuration.security.master_key_path = Some(keyring.display().to_string());
        let database = Database::open(&configuration).map_err(|error| error.to_string())?;
        if options.rotate_keyring {
            let active = database
                .rotate_keyring()
                .map_err(|error| error.to_string())?;
            println!("active encryption key: {active}");
        }
        if options.retire_old_keys {
            let retired = database
                .retire_old_keys()
                .map_err(|error| error.to_string())?;
            println!("retired encryption keys: {retired}");
        }
        return Ok(());
    }
    if options.interactive {
        return interactive(options);
    }
    let sql = statement(&options)?;
    if options.embedded {
        let configuration = storage_config(&options);
        let database = Database::open(&configuration).map_err(|error| error.to_string())?;
        let result = database
            .execute_as(&Session::system(), &sql)
            .map_err(|error| error.to_string())?;
        print_rows(
            result
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            &result.rows,
            result.message,
            result.affected,
        );
        return Ok(());
    }
    let token = options
        .token
        .ok_or_else(|| "no token supplied; set SPYD_TOKEN or pass --token".to_owned())?;
    let mut client = Client::connect(
        &options.address,
        &token,
        options.ca.as_deref(),
        options.server_name.as_deref(),
    )
    .map_err(|error| error.to_string())?;
    let outcome = client.execute(&sql).map_err(|error| error.to_string())?;
    print_rows(
        outcome
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect(),
        &outcome.rows,
        outcome.message,
        outcome.affected,
    );
    Ok(())
}

fn interactive(options: Options) -> Result<(), String> {
    if options.embedded {
        let configuration = storage_config(&options);
        let database = Database::open(&configuration).map_err(|error| error.to_string())?;
        repl(|sql| {
            database
                .execute_as(&Session::system(), sql)
                .map(|result| {
                    print_rows(
                        result
                            .columns
                            .iter()
                            .map(|column| column.name.clone())
                            .collect(),
                        &result.rows,
                        result.message,
                        result.affected,
                    );
                })
                .map_err(|error| error.to_string())
        })
    } else {
        let token = options
            .token
            .ok_or_else(|| "no token supplied; set SPYD_TOKEN or pass --token".to_owned())?;
        let mut client = Client::connect(
            &options.address,
            &token,
            options.ca.as_deref(),
            options.server_name.as_deref(),
        )
        .map_err(|error| error.to_string())?;
        repl(|sql| {
            client
                .execute(sql)
                .map(|outcome| {
                    print_rows(
                        outcome
                            .columns
                            .iter()
                            .map(|column| column.name.clone())
                            .collect(),
                        &outcome.rows,
                        outcome.message,
                        outcome.affected,
                    );
                })
                .map_err(|error| error.to_string())
        })
    }
}

fn repl(mut execute: impl FnMut(&str) -> Result<(), String>) -> Result<(), String> {
    use std::io::{BufRead, Write};
    let stdin = std::io::stdin();
    let mut input = stdin.lock();
    println!("SpydDB interactive shell. Type :help for commands.");
    loop {
        print!("spyd> ");
        std::io::stdout()
            .flush()
            .map_err(|error| format!("the prompt cannot be written: {error}"))?;
        let mut line = String::new();
        let read = input
            .read_line(&mut line)
            .map_err(|error| format!("the input cannot be read: {error}"))?;
        if read == 0 {
            break;
        }
        let statement = line.trim();
        if statement.is_empty() {
            continue;
        }
        match statement {
            ":quit" | ":exit" | "\\q" => break,
            ":help" => {
                println!(
                    "  :help, :quit\n  any other line is sent as one SpydQL statement\n  \
                     multi-line statements are not supported in the shell; use --query for those"
                );
            }
            _ => {
                if let Err(error) = execute(statement) {
                    eprintln!("error: {error}");
                }
            }
        }
    }
    Ok(())
}

fn print_rows(columns: Vec<String>, rows: &[Vec<Value>], message: Option<String>, affected: u64) {
    if !columns.is_empty() {
        println!("{}", columns.join("\t"));
    }
    for row in rows {
        println!(
            "{}",
            row.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\t")
        );
    }
    if let Some(message) = message {
        println!("{message}");
    }
    if affected > 0 {
        println!("{affected} rows affected");
    }
}

fn statement(options: &Options) -> Result<String, String> {
    match &options.query {
        Some(query) => Ok(query.clone()),
        None => {
            let mut query = String::new();
            std::io::Read::read_to_string(&mut std::io::stdin(), &mut query)
                .map_err(|error| format!("the query cannot be read: {error}"))?;
            Ok(query)
        }
    }
}

fn has_extension(path: &std::path::Path, extension: &str) -> bool {
    path.extension()
        .is_some_and(|value| value.eq_ignore_ascii_case(extension))
}

fn options(args: Vec<String>) -> Result<Options, String> {
    let mut arguments = args.into_iter().skip(1);
    let mut address = std::env::var("SPYD_ADDRESS").unwrap_or_else(|_| "127.0.0.1:5433".to_owned());
    let mut token = std::env::var("SPYD_TOKEN").ok();
    let mut ca = None;
    let mut server_name = None;
    let mut query = None;
    let mut embedded = false;
    let mut keyring = None;
    let mut rotate_keyring = false;
    let mut retire_old_keys = false;
    let mut storage_key = None;
    let mut old_storage_keys = Vec::new();
    let mut rotate_storage = false;
    let mut retire_storage_keys = false;
    let mut rebuild_to = None;
    let mut dump = None;
    let mut restore = None;
    let mut dump_sql = None;
    let mut restore_sql = None;
    let mut export = None;
    let mut export_format = None;
    let mut export_compression = None;
    let mut export_columns = None;
    let mut export_header = true;
    let mut export_overwrite = false;
    let mut interactive = false;
    let mut data = std::env::var("SPYD_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("spyd-data"));
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--address" => address = next(&mut arguments, "--address")?,
            "--token" => token = Some(next(&mut arguments, "--token")?),
            "--ca" => ca = Some(PathBuf::from(next(&mut arguments, "--ca")?)),
            "--server-name" => server_name = Some(next(&mut arguments, "--server-name")?),
            "--query" => query = Some(next(&mut arguments, "--query")?),
            "--embedded" => embedded = true,
            "--keyring" => keyring = Some(PathBuf::from(next(&mut arguments, "--keyring")?)),
            "--rotate-keyring" => rotate_keyring = true,
            "--retire-old-keys" => retire_old_keys = true,
            "--storage-key" => {
                storage_key = Some(PathBuf::from(next(&mut arguments, "--storage-key")?))
            }
            "--old-storage-key" => {
                old_storage_keys.push(PathBuf::from(next(&mut arguments, "--old-storage-key")?))
            }
            "--rotate-storage" => rotate_storage = true,
            "--retire-storage-keys" => retire_storage_keys = true,
            "--rebuild-to" => {
                rebuild_to = Some(PathBuf::from(next(&mut arguments, "--rebuild-to")?))
            }
            "--dump" => dump = Some(PathBuf::from(next(&mut arguments, "--dump")?)),
            "--restore" => restore = Some(PathBuf::from(next(&mut arguments, "--restore")?)),
            "--dump-sql" => dump_sql = Some(PathBuf::from(next(&mut arguments, "--dump-sql")?)),
            "--restore-sql" => {
                restore_sql = Some(PathBuf::from(next(&mut arguments, "--restore-sql")?))
            }
            "--export" => export = Some(PathBuf::from(next(&mut arguments, "--export")?)),
            "--export-format" => {
                let value = next(&mut arguments, "--export-format")?;
                export_format =
                    Some(ExportFormat::parse(&value).map_err(|error| error.to_string())?);
            }
            "--export-compress" => {
                let value = next(&mut arguments, "--export-compress")?;
                export_compression =
                    Some(ExportCompression::parse(&value).map_err(|error| error.to_string())?);
            }
            "--export-columns" => {
                export_columns = Some(PathBuf::from(next(&mut arguments, "--export-columns")?))
            }
            "--export-no-header" => export_header = false,
            "--export-overwrite" => export_overwrite = true,
            "--interactive" | "-i" => interactive = true,
            "--data" => data = PathBuf::from(next(&mut arguments, "--data")?),
            "--help" | "-h" => {
                println!(
                    "usage: spyd-cli --embedded --data DIR --query SQL\n\
                     or:    spyd-cli [--address HOST:PORT] [--ca FILE --server-name NAME] --query SQL\n\
                     or:    spyd-cli --embedded --data DIR --interactive\n\
                     token: --token or SPYD_TOKEN (preferred) when not embedded
                     keys:  --embedded --data DIR --keyring FILE --rotate-keyring
                            or --retire-old-keys
                     storage: --embedded --data DIR --storage-key FILE [--old-storage-key FILE]
                              [--rotate-storage] [--retire-storage-keys]
                              [--rebuild-to DIR]
                     dump:  --embedded --data DIR --dump FILE
                     restore: --embedded --data DIR --restore FILE
                     sql:   --embedded --data DIR --dump-sql FILE
                            --embedded --data DIR --restore-sql FILE
                     export: --embedded --data DIR --query SQL --export FILE
                             [--export-format csv|json|ndjson] [--export-compress none|gzip]
                             [--export-no-header] [--export-overwrite] [--export-columns FILE]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown option `{other}`")),
        }
    }
    if ca.is_some() && server_name.is_none() {
        return Err("TLS needs --server-name as well as --ca".to_owned());
    }
    if !embedded && token.is_none() {
        return Err("no token supplied; set SPYD_TOKEN or pass --token".to_owned());
    }
    Ok(Options {
        address,
        token,
        ca,
        server_name,
        query,
        embedded,
        interactive,
        data,
        keyring,
        rotate_keyring,
        retire_old_keys,
        storage_key,
        old_storage_keys,
        rotate_storage,
        retire_storage_keys,
        rebuild_to,
        dump,
        restore,
        dump_sql,
        restore_sql,
        export,
        export_format,
        export_compression,
        export_columns,
        export_header,
        export_overwrite,
    })
}

fn next(arguments: &mut impl Iterator<Item = String>, option: &str) -> Result<String, String> {
    arguments
        .next()
        .ok_or_else(|| format!("{option} needs a value"))
}
