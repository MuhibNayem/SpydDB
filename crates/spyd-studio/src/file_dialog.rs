//! Lightweight native Linux file/folder picker using `zenity` or `kdialog`.

use std::path::PathBuf;
use std::process::Command;

/// Pick a directory using the native Linux desktop dialog (`zenity` or `kdialog`).
pub fn pick_folder(title: &str) -> Option<PathBuf> {
    if let Some(path) = run_picker(
        "zenity",
        &["--file-selection", "--directory", "--title", title],
    ) {
        return Some(path);
    }
    run_picker(
        "kdialog",
        &["--getexistingdirectory", ".", "--title", title],
    )
}

/// Pick a single file using the native Linux desktop dialog.
pub fn pick_file(title: &str) -> Option<PathBuf> {
    if let Some(path) = run_picker("zenity", &["--file-selection", "--title", title]) {
        return Some(path);
    }
    run_picker("kdialog", &["--getopenfilename", ".", "--title", title])
}

/// Choose a save-file path using the native Linux desktop dialog.
pub fn save_file(title: &str, default_name: &str) -> Option<PathBuf> {
    if let Some(path) = run_picker(
        "zenity",
        &[
            "--file-selection",
            "--save",
            "--confirm-overwrite",
            "--filename",
            default_name,
            "--title",
            title,
        ],
    ) {
        return Some(path);
    }
    run_picker(
        "kdialog",
        &["--getsavefilename", default_name, "--title", title],
    )
}

fn run_picker(bin: &str, args: &[&str]) -> Option<PathBuf> {
    let output = Command::new(bin).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    if text.is_empty() {
        None
    } else {
        Some(PathBuf::from(text))
    }
}
