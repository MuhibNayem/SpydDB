//! Embedded SpydDB Web Studio static bundle.
//!
//! Served read-only from `/`, `/studio`, `/studio/app.css`, `/studio/app.js`,
//! and `/studio/icon.svg`. The bundle carries zero runtime credentials or
//! database metadata; every catalog item, row, search hit, security rule, and
//! metric comes from authenticated `/v1/*` endpoints.

pub(crate) const INDEX_HTML: &str = include_str!("studio/index.html");
pub(crate) const APP_CSS: &str = include_str!("studio/app.css");
pub(crate) const APP_JS: &str = include_str!("studio/app.js");
pub(crate) const ICON_SVG: &str = include_str!("studio/icon.svg");
pub(crate) const BG_SVG: &str = include_str!("studio/bg.svg");
