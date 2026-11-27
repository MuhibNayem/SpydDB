//! Embedded SpydDB Web Studio.
//!
//! The Svelte app in `crates/spyd-server/studio/` is built by this crate's
//! build script and every file is embedded in the binary. It is served
//! read-only under `/studio`; any other `/studio/...` path without a file
//! extension answers with the app shell so deep links and reloads work. The
//! bundle carries no credentials or database metadata: every catalog item,
//! row, search hit, security rule, and metric comes from authenticated `/v1/*`
//! endpoints.

include!(concat!(env!("OUT_DIR"), "/studio_files.rs"));

/// One embedded file.
pub(crate) struct StudioFile {
    pub(crate) content_type: &'static str,
    pub(crate) body: &'static [u8],
    /// Fingerprinted build output that may be cached forever.
    pub(crate) immutable: bool,
}

/// Resolve a request path to an embedded file, falling back to the app shell
/// for client-side routes.
pub(crate) fn lookup(path: &str) -> Option<StudioFile> {
    let path = if path == "/" || path == "/studio" || path == "/studio/" {
        "/studio/index.html"
    } else {
        path
    };
    if let Some(file) = find(path) {
        return Some(file);
    }
    let last = path.rsplit('/').next().unwrap_or_default();
    if path.starts_with("/studio/") && !last.contains('.') {
        return find("/studio/index.html");
    }
    None
}

fn find(path: &str) -> Option<StudioFile> {
    STUDIO_FILES
        .iter()
        .find(|(name, _, _)| *name == path)
        .map(|(name, content_type, body)| StudioFile {
            content_type,
            body,
            immutable: name.starts_with("/studio/assets/"),
        })
}
