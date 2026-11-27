//! The interactive shell in a real pseudo-terminal: line editing, history,
//! completion, multi-line input, meta-commands, and Ctrl-C.
//!
//! Each test starts `spyd shell` on the slave side of a pty, as its
//! controlling terminal, and types into the master side as a person would.
#![cfg(unix)]

use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::FromRawFd;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::{ClientIdentity, Server, ServerConfig, ServerHandle};
use tempfile::TempDir;

const TOKEN: &str = "shell-admin-token";
const PROMPT: &str = "spyd> ";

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

/// A server with `notes`, and with two 5,000-row collections whose cross
/// join runs long enough to be interrupted when `bulk` is set.
fn server(directory: &Path, bulk: bool) -> ServerHandle {
    let database = Database::open(&engine(directory)).unwrap();
    database
        .execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    database
        .execute("create collection notes { id: u64 primary, title: text, body: text }")
        .unwrap();
    database
        .execute(
            "notes | insert [{ id: 1, title: \"alpha\", body: \"raft\" }, \
             { id: 2, title: \"beta\", body: \"vector\" }]",
        )
        .unwrap();
    if bulk {
        for collection in ["rows", "more"] {
            database
                .execute(&format!(
                    "create collection {collection} {{ id: u64 primary, value: u64 }}"
                ))
                .unwrap();
            let values = (0..5_000u64)
                .map(|id| format!("{{ id: {id}, value: {id} }}"))
                .collect::<Vec<_>>()
                .join(",");
            database
                .execute(&format!("{collection} | insert [{values}]"))
                .unwrap();
        }
    }
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![ClientIdentity {
            token: TOKEN.to_owned(),
            user: "admin".to_owned(),
            roles: vec!["admin".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        grpc_bind: Some("127.0.0.1:0".to_owned()),
        idle_timeout: Duration::from_secs(60),
        metrics_bind: None,
        ..ServerConfig::default()
    };
    Server::start(Arc::new(database), engine(directory), config).unwrap()
}

/// `spyd shell` attached to a pseudo-terminal.
struct Terminal {
    master: File,
    screen: Arc<Mutex<Vec<u8>>>,
    child: Child,
    /// Where the next [`Terminal::expect`] starts reading.
    cursor: usize,
}

impl Terminal {
    fn spawn(home: &Path, args: &[&str]) -> Terminal {
        let mut master = 0;
        let mut slave = 0;
        let size = libc::winsize {
            ws_row: 40,
            ws_col: 160,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        // SAFETY: openpty writes two descriptors that we then own.
        let opened = unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null(),
                &size,
            )
        };
        assert_eq!(opened, 0, "openpty failed");
        // SAFETY: both descriptors are open and owned by nothing else.
        let (master, slave) = unsafe { (File::from_raw_fd(master), File::from_raw_fd(slave)) };
        let mut command = Command::new(env!("CARGO_BIN_EXE_spyd"));
        command
            .args(args)
            .env_clear()
            .env("HOME", home)
            .env("SPYD_CONFIG", home.join("config.toml"))
            .env("XDG_STATE_HOME", home.join("state"))
            .env("TERM", "xterm")
            .env("PAGER", "cat")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave));
        // SAFETY: only async-signal-safe calls run between fork and exec.
        unsafe {
            command.pre_exec(|| {
                // A new session whose controlling terminal is the pty, so a
                // typed Ctrl-C raises SIGINT in the shell as it would for a
                // person at a terminal.
                if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().unwrap();
        drop(command);
        let screen = Arc::new(Mutex::new(Vec::new()));
        let mut reader = master.try_clone().unwrap();
        let mut answer = master.try_clone().unwrap();
        let output = Arc::clone(&screen);
        std::thread::spawn(move || {
            let mut buffer = [0u8; 4096];
            // Reading fails with EIO once the shell exits and closes the pty.
            while let Ok(read) = reader.read(&mut buffer) {
                if read == 0 {
                    break;
                }
                let chunk = &buffer[..read];
                // The line editor may ask where the cursor is; answer as a
                // terminal does, at the start of a line.
                if chunk.windows(4).any(|window| window == b"\x1b[6n") {
                    let _ = answer.write_all(b"\x1b[1;1R");
                }
                output.lock().unwrap().extend_from_slice(chunk);
            }
        });
        Terminal {
            master,
            screen,
            child,
            cursor: 0,
        }
    }

    fn send(&mut self, keys: &str) {
        self.master.write_all(keys.as_bytes()).unwrap();
        self.master.flush().unwrap();
    }

    /// Type a line and press Enter.
    fn line(&mut self, text: &str) {
        self.send(text);
        self.send("\r");
    }

    /// Type a line, press Enter, and return everything printed up to the
    /// next prompt: the echo of the line, then its output.
    ///
    /// The line editor repaints the prompt with the accepted line, so a
    /// prompt alone does not mark the end of the output: the screen has to
    /// end with a fresh prompt and stay quiet for a moment.
    fn run(&mut self, text: &str) -> String {
        self.line(text);
        self.settle()
    }

    /// Wait until the screen ends with a prompt and nothing more arrives,
    /// and return what was printed since the cursor.
    fn settle(&mut self) -> String {
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut seen = self.screen.lock().unwrap().len();
        let mut quiet_since = Instant::now();
        loop {
            std::thread::sleep(Duration::from_millis(20));
            let length = self.screen.lock().unwrap().len();
            if length != seen {
                seen = length;
                quiet_since = Instant::now();
            }
            let text = self.text();
            let start = self.cursor.min(text.len());
            let quiet = quiet_since.elapsed() > Duration::from_millis(300);
            if quiet && text.len() > start && text.ends_with(PROMPT) {
                let printed = text[start..text.len() - PROMPT.len()].to_owned();
                self.cursor = text.len();
                return printed;
            }
            if Instant::now() > deadline {
                panic!(
                    "timed out waiting for the prompt; screen after the cursor:\n{}",
                    &text[start..]
                );
            }
        }
    }

    /// The screen so far, without terminal control sequences.
    fn text(&self) -> String {
        strip_escapes(&self.screen.lock().unwrap())
    }

    /// Wait until `needle` appears after the cursor, and move past it.
    /// Returns what was printed between the cursor and the needle.
    fn expect(&mut self, needle: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let text = self.text();
            if let Some(at) = text[self.cursor.min(text.len())..].find(needle) {
                let start = self.cursor.min(text.len());
                let found = text[start..start + at].to_owned();
                self.cursor = start + at + needle.len();
                return found;
            }
            if Instant::now() > deadline {
                panic!(
                    "timed out waiting for {needle:?}; the screen after the cursor is:\n{}",
                    &text[self.cursor.min(text.len())..]
                );
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Wait for the shell to exit and return whether it succeeded.
    fn finish(mut self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status.success();
            }
            if Instant::now() > deadline {
                let _ = self.child.kill();
                panic!("the shell did not exit; screen:\n{}", self.text());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

/// Remove CSI (`ESC [ ... final`) and other two-byte escape sequences, and
/// carriage returns, leaving the text a person would read.
fn strip_escapes(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(character) = chars.next() {
        match character {
            '\u{1b}' => {
                if chars.next() == Some('[') {
                    for next in chars.by_ref() {
                        if ('@'..='~').contains(&next) {
                            break;
                        }
                    }
                }
            }
            '\r' => {}
            other => out.push(other),
        }
    }
    out
}

fn wire(handle: &ServerHandle) -> String {
    format!("spydwire://{}", handle.address())
}

#[test]
fn the_shell_edits_completes_and_remembers_in_a_terminal() {
    let directory = TempDir::new().unwrap();
    let home = TempDir::new().unwrap();
    let handle = server(directory.path(), false);
    let url = wire(&handle);
    let mut terminal = Terminal::spawn(
        home.path(),
        &["--url", &url, "--token", TOKEN, "--no-pager", "shell"],
    );
    terminal.expect("Type \\? for help");
    terminal.expect(PROMPT);

    // Meta-commands read the catalog over the SpydWire connection itself.
    let tables = terminal.run("\\dt");
    assert!(tables.contains("notes"), "{tables}");
    let described = terminal.run("\\d notes");
    assert!(
        described.contains("title") && described.contains("body"),
        "{described}"
    );

    // A statement inside an open brace continues on the next line.
    terminal.line("notes | insert {");
    let inserted = terminal.run("id: 3, title: \"gamma\", body: \"pty\" }");
    assert!(!inserted.contains("error"), "{inserted}");
    let read = terminal.run("notes | where id == 3 | pick title");
    assert!(read.contains("gamma") && read.contains("(1 row)"), "{read}");

    // Tab completes a collection name from the catalog.
    terminal.send("note\t");
    terminal.expect("notes");
    let completed = terminal.run(" | where id == 2 | pick title");
    assert!(
        completed.contains("beta") && !completed.contains("error"),
        "{completed}"
    );

    // Expanded output and timing.
    let expanded = terminal.run("\\x");
    assert!(expanded.contains("Expanded display is on."), "{expanded}");
    let record = terminal.run("notes | where id == 1 | pick title");
    assert!(record.contains("alpha"), "{record}");
    let plain = terminal.run("\\x off");
    assert!(plain.contains("Expanded display is off."), "{plain}");
    let timing = terminal.run("\\timing on");
    assert!(timing.contains("Timing is on."), "{timing}");
    let timed = terminal.run("notes | count");
    assert!(timed.contains("Time:") && timed.contains('3'), "{timed}");

    // Up recalls the previous statement from history.
    terminal.send("\x1b[A");
    let recalled = terminal.run("");
    assert!(
        recalled.contains("notes | count") && recalled.contains("Time:"),
        "{recalled}"
    );

    // Ctrl-C at the prompt discards the line being typed.
    terminal.send("this is not a statement");
    terminal.send("\x03");
    terminal.settle();
    let after = terminal.run("notes | count");
    assert!(
        after.contains("Time:") && !after.contains("error"),
        "{after}"
    );

    // A line that mentions a password stays out of the history.
    terminal.run("notes | where title == \"password\" | count");
    terminal.line("\\q");
    assert!(terminal.finish(), "the shell exits cleanly on \\q");

    let history_path = home.path().join("state").join("spyddb").join("history");
    let history = std::fs::read_to_string(&history_path).unwrap();
    assert!(history.contains("\\dt"), "{history}");
    assert!(history.contains("notes | count"), "{history}");
    assert!(!history.contains("password"), "{history}");
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(&history_path)
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o077, 0, "the history is private: {mode:o}");

    // A new shell starts with the saved history.
    let mut again = Terminal::spawn(
        home.path(),
        &["--url", &url, "--token", TOKEN, "--no-pager", "shell"],
    );
    again.expect(PROMPT);
    again.send("\x1b[A");
    again.expect("\\q");
    again.send("\r");
    assert!(again.finish(), "the recalled \\q quits");
    handle.shutdown();
}

#[test]
fn ctrl_c_stops_a_running_spydwire_statement() {
    let directory = TempDir::new().unwrap();
    let home = TempDir::new().unwrap();
    let handle = server(directory.path(), true);
    let url = wire(&handle);
    let mut terminal = Terminal::spawn(
        home.path(),
        &["--url", &url, "--token", TOKEN, "--no-pager", "shell"],
    );
    let banner = terminal.expect("spyd> ");
    assert!(
        !banner.contains("cannot stop"),
        "SpydWire statements are cancellable: {banner}"
    );
    let started = Instant::now();
    terminal.line("rows | cross_join more | count");
    std::thread::sleep(Duration::from_millis(400));
    terminal.send("\x03");
    terminal.expect("cancelled");
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the statement stopped promptly: {:?}",
        started.elapsed()
    );
    terminal.expect("spyd> ");
    // The connection still serves statements.
    terminal.line("notes | count");
    terminal.expect("2");
    terminal.expect("spyd> ");
    terminal.line("\\q");
    assert!(terminal.finish());
    handle.shutdown();
}

#[test]
fn catalog_commands_need_no_http_api_on_a_grpc_target() {
    let directory = TempDir::new().unwrap();
    let home = TempDir::new().unwrap();
    let handle = server(directory.path(), false);
    let url = format!("grpc://{}", handle.grpc_address().unwrap());
    let mut terminal = Terminal::spawn(
        home.path(),
        &["--url", &url, "--token", TOKEN, "--no-pager", "shell"],
    );
    terminal.expect(PROMPT);
    let tables = terminal.run("\\dt");
    assert!(
        tables.contains("notes") && !tables.contains("error"),
        "{tables}"
    );
    let described = terminal.run("\\d notes");
    assert!(
        described.contains("title") && described.contains("body"),
        "{described}"
    );
    // Completion reads the same catalog.
    terminal.send("note\t");
    terminal.expect("notes");
    let completed = terminal.run(" | count");
    assert!(
        completed.contains('2') && !completed.contains("error"),
        "{completed}"
    );
    terminal.line("\\q");
    assert!(terminal.finish());
    handle.shutdown();
}
