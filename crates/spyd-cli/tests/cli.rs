//! The `spyd` binary end to end, against a running server.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value as JsonValue;
use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::{
    ClientIdentity, ScramIdentity, ScramVerifier, Server, ServerConfig, ServerHandle,
};
use tempfile::TempDir;

const TOKEN: &str = "cli-admin-token";

struct Fixture {
    _directory: TempDir,
    home: TempDir,
    server: ServerHandle,
}

impl Fixture {
    fn wire(&self) -> String {
        format!("spydwire://{}", self.server.address())
    }
    fn http(&self) -> String {
        format!("http://{}", self.server.http_address().unwrap())
    }
    fn grpc(&self) -> String {
        format!("grpc://{}", self.server.grpc_address().unwrap())
    }

    /// Run `spyd` with a private config home and no ambient SPYD_* settings.
    fn spyd(&self, args: &[&str]) -> Output {
        self.spyd_with(args, None, &[])
    }

    fn spyd_with(&self, args: &[&str], stdin: Option<&str>, env: &[(&str, &str)]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spyd"));
        command
            .args(args)
            .env_clear()
            .env("HOME", self.home.path())
            .env("SPYD_CONFIG", self.home.path().join("config.toml"))
            .env("XDG_STATE_HOME", self.home.path().join("state"))
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (name, value) in env {
            command.env(name, value);
        }
        let mut child = command.spawn().unwrap();
        if let Some(text) = stdin {
            child
                .stdin
                .take()
                .unwrap()
                .write_all(text.as_bytes())
                .unwrap();
        }
        child.wait_with_output().unwrap()
    }
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn ok(output: Output) -> String {
    assert!(
        output.status.success(),
        "exit {:?}\nstdout: {}\nstderr: {}",
        output.status.code(),
        stdout(&output),
        String::from_utf8_lossy(&output.stderr)
    );
    stdout(&output)
}

fn engine(directory: &Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        ..NetworkConfig::default()
    };
    config
}

fn start() -> Fixture {
    let directory = TempDir::new().unwrap();
    let database = Database::open(&engine(directory.path())).unwrap();
    database
        .execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    database
        .execute("create collection notes { id: u64 primary, title: text, body: text }")
        .unwrap();
    database
        .execute(
            "notes | insert [{ id: 1, title: \"alpha\", body: \"raft consensus\" }, \
             { id: 2, title: \"beta\", body: \"vector search\" }]",
        )
        .unwrap();
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        http_bind: Some("127.0.0.1:0".to_owned()),
        grpc_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![ClientIdentity {
            token: TOKEN.to_owned(),
            user: "admin".to_owned(),
            roles: vec!["admin".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        scram: vec![ScramIdentity {
            user: "alice".to_owned(),
            verifier: ScramVerifier::new_password("correct horse", 4_096).unwrap(),
            roles: vec!["admin".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        idle_timeout: Duration::from_secs(5),
        metrics_bind: None,
        ..ServerConfig::default()
    };
    let server = Server::start(Arc::new(database), engine(directory.path()), config).unwrap();
    Fixture {
        _directory: directory,
        home: TempDir::new().unwrap(),
        server,
    }
}

#[test]
fn statements_run_over_every_transport_with_every_output_format() {
    let fixture = start();
    let wire = fixture.wire();
    let http = fixture.http();
    let grpc = fixture.grpc();
    for url in [&wire, &http, &grpc] {
        let text = ok(fixture.spyd(&[
            "--url",
            url,
            "--token",
            TOKEN,
            "-o",
            "csv",
            "sql",
            "notes | sort id | pick id, title",
        ]));
        assert_eq!(text, "id,title\n1,alpha\n2,beta\n", "{url}");
    }
    let json: JsonValue = serde_json::from_str(&ok(fixture.spyd(&[
        "--url",
        &wire,
        "--token",
        TOKEN,
        "-o",
        "json",
        "sql",
        "notes | where id == $1 | pick title",
        "-p",
        "2",
    ])))
    .unwrap();
    assert_eq!(json, serde_json::json!([{ "title": "beta" }]));
    let yaml = ok(fixture.spyd(&[
        "--url",
        &http,
        "--token",
        TOKEN,
        "-o",
        "yaml",
        "sql",
        "notes | where id == 1 | pick id, title",
    ]));
    assert_eq!(yaml, "- id: 1\n  title: alpha\n");
    let table = ok(fixture.spyd(&[
        "--url",
        &wire,
        "--token",
        TOKEN,
        "-o",
        "table",
        "sql",
        "notes | count",
    ]));
    assert!(table.contains("(1 row)"), "{table}");
    // Several statements, a file, and standard input.
    let script = fixture.home.path().join("script.spyd");
    std::fs::write(
        &script,
        "notes | insert { id: 3, title: \"gamma\" };\nnotes | count;\n",
    )
    .unwrap();
    let text = ok(fixture.spyd(&[
        "--url",
        &wire,
        "--token",
        TOKEN,
        "-o",
        "tsv",
        "--no-header",
        "sql",
        "-f",
        script.to_str().unwrap(),
    ]));
    assert!(text.ends_with("3\n"), "{text}");
    let piped = fixture.spyd_with(
        &["--url", &wire, "--token", TOKEN, "-o", "tsv", "--no-header"],
        Some("notes | count;"),
        &[],
    );
    assert_eq!(ok(piped), "3\n");
}

#[test]
fn scram_authenticates_over_spydwire_and_a_wrong_password_exits_3() {
    let fixture = start();
    let wire = fixture.wire();
    let text = ok(fixture.spyd_with(
        &[
            "--url",
            &wire,
            "--user",
            "alice",
            "--auth",
            "scram",
            "-o",
            "tsv",
            "--no-header",
            "sql",
            "notes | count",
        ],
        None,
        &[("SPYD_PASSWORD", "correct horse")],
    ));
    assert_eq!(text, "2\n");
    let wrong = fixture.spyd_with(
        &[
            "--url",
            &wire,
            "--user",
            "alice",
            "--auth",
            "scram",
            "sql",
            "notes | count",
        ],
        None,
        &[("SPYD_PASSWORD", "wrong")],
    );
    assert_eq!(
        wrong.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&wrong.stderr)
    );
}

#[test]
fn api_subcommands_reach_the_server() {
    let fixture = start();
    let http = fixture.http();
    let base = ["--http", http.as_str(), "--token", TOKEN, "-o", "json"];
    let run = |extra: &[&str]| -> JsonValue {
        let args: Vec<&str> = base.iter().copied().chain(extra.iter().copied()).collect();
        serde_json::from_str(&ok(fixture.spyd(&args))).unwrap()
    };
    assert_eq!(run(&["health"])["status"], "ok");
    assert_eq!(run(&["whoami"])["user"], "admin");
    assert!(run(&["stats"]).is_object());
    let databases = run(&["db", "list"]);
    assert_eq!(databases["databases"][0]["name"], "spyddb");
    assert_eq!(run(&["db", "create", "reports"])["created"], true);
    assert_eq!(run(&["db", "drop", "reports", "--yes"])["dropped"], true);
    let notes = run(&["catalog", "notes"]);
    assert_eq!(notes["name"], "notes");
    assert_eq!(notes["kind"], "collection");
    assert!(run(&["api", "GET", "/v1/session"])["user"].is_string());
    assert!(run(&["cluster", "topology"]).is_object());
    assert!(run(&["replication", "status"]).is_object());
    assert!(
        run(&["alerts", "rule", "list"]).is_object() || run(&["alerts", "rule", "list"]).is_array()
    );
    assert!(run(&["audit", "verify"])["verified"].as_bool().unwrap());
    let found = run(&["search", "raft", "-c", "notes"]);
    assert!(found.to_string().contains("alpha"), "{found}");
}

#[test]
fn errors_map_to_exit_codes() {
    let fixture = start();
    let http = fixture.http();
    let bad_token = fixture.spyd(&["--http", &http, "--token", "nope", "stats"]);
    assert_eq!(bad_token.status.code(), Some(3));
    let missing = fixture.spyd(&[
        "--http",
        &http,
        "--token",
        TOKEN,
        "catalog",
        "no_such_thing",
    ]);
    assert_eq!(missing.status.code(), Some(4));
    let refused = fixture.spyd(&[
        "--url",
        "spydwire://127.0.0.1:1",
        "--token",
        TOKEN,
        "sql",
        "x | count",
    ]);
    assert_eq!(
        refused.status.code(),
        Some(5),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let usage = fixture.spyd(&["sql", "--no-such-flag"]);
    assert_eq!(usage.status.code(), Some(2));
    let failed = fixture.spyd(&[
        "--url",
        &fixture.wire(),
        "--token",
        TOKEN,
        "sql",
        "no_such_collection | count",
    ]);
    assert_eq!(failed.status.code(), Some(1));
}

#[test]
fn profiles_hold_connections_but_never_secrets() {
    let fixture = start();
    let wire = fixture.wire();
    let http = fixture.http();
    ok(fixture.spyd(&[
        "--url", &wire, "--http", &http, "-o", "tsv", "config", "set", "local",
    ]));
    let refused = fixture.spyd(&["--token", TOKEN, "config", "set", "leaky"]);
    assert_eq!(
        refused.status.code(),
        Some(2),
        "a token is never written to the profile"
    );
    assert!(ok(fixture.spyd(&["config", "list"])).contains("* local"));
    let shown = ok(fixture.spyd(&["config", "show", "local"]));
    assert!(shown.contains(&wire) && !shown.contains(TOKEN), "{shown}");
    let text = ok(fixture.spyd_with(
        &["--no-header", "sql", "notes | count"],
        None,
        &[("SPYD_TOKEN", TOKEN)],
    ));
    assert_eq!(text, "2\n");
}

#[test]
fn completions_help_and_the_legacy_flags_still_work() {
    let fixture = start();
    assert!(ok(fixture.spyd(&["completions", "bash"])).contains("_spyd"));
    let help = ok(fixture.spyd(&["--help"]));
    for command in [
        "sql",
        "shell",
        "cluster",
        "backup",
        "apm",
        "alerts",
        "replication",
        "keys",
    ] {
        assert!(help.contains(command), "{command} is in --help");
    }
    // The original interface: `--query` against a SpydWire address.
    let legacy = fixture.spyd_with(
        &[
            "--address",
            &fixture.server.address().to_string(),
            "--query",
            "notes | count",
        ],
        None,
        &[("SPYD_TOKEN", TOKEN)],
    );
    let text = ok(legacy);
    assert!(text.contains('2'), "{text}");
    // And embedded mode through a target URL.
    let directory = TempDir::new().unwrap();
    let embedded = format!("embedded:{}", directory.path().display());
    ok(fixture.spyd(&[
        "--url",
        &embedded,
        "sql",
        "create collection t { id: u64 primary }; t | insert { id: 1 }",
    ]));
    assert_eq!(
        ok(fixture.spyd(&[
            "--url",
            &embedded,
            "-o",
            "tsv",
            "--no-header",
            "sql",
            "t | count"
        ])),
        "1\n"
    );
}
