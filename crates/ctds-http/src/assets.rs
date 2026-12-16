//! Compile-time embedded 4SEAS cockpit static UI assets (`[AMBIGUITY-06] = A`) with optional
//! traversal-proof `--static-dir` runtime override.
//!
//! By default, all five Vanilla HTML/CSS/JS assets from `development/ctds/room_display/static/`
//! are embedded directly into the Rust binary via `include_bytes!`, preserving single-binary
//! zero-external-file deployment while keeping the canonical static files untouched in place.

use std::borrow::Cow;
use std::fs;
use std::path::{Path, PathBuf};

use crate::error::HttpError;

const EMBEDDED_PREVIEW_HTML: &[u8] =
    include_bytes!("../../../development/ctds/room_display/static/preview.html");
const EMBEDDED_PREVIEW_CSS: &[u8] =
    include_bytes!("../../../development/ctds/room_display/static/preview.css");
const EMBEDDED_PREVIEW_JS: &[u8] =
    include_bytes!("../../../development/ctds/room_display/static/preview.js");
const EMBEDDED_ADMIN_HTML: &[u8] =
    include_bytes!("../../../development/ctds/room_display/static/admin.html");
const EMBEDDED_ADMIN_JS: &[u8] =
    include_bytes!("../../../development/ctds/room_display/static/admin.js");

/// Closed enumeration of the five allowlisted static UI files served by CTDS.
///
/// Using a closed enum rather than joining arbitrary request path segments makes path traversal
/// (`../`) structurally unrepresentable even when `--static-dir` is enabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StaticAssetId {
    /// Main 4SEAS cockpit HTML (`preview.html`).
    PreviewHtml,
    /// Main 4SEAS cockpit stylesheet (`preview.css`).
    PreviewCss,
    /// Main 4SEAS cockpit logic (`preview.js`).
    PreviewJs,
    /// Loopback display-field configuration HTML (`admin.html`).
    AdminHtml,
    /// Loopback display-field configuration script (`admin.js`).
    AdminJs,
}

impl StaticAssetId {
    /// Canonical single-segment filename inside `static/`.
    #[must_use]
    pub const fn filename(self) -> &'static str {
        match self {
            Self::PreviewHtml => "preview.html",
            Self::PreviewCss => "preview.css",
            Self::PreviewJs => "preview.js",
            Self::AdminHtml => "admin.html",
            Self::AdminJs => "admin.js",
        }
    }

    /// Exact UTF-8 `Content-Type` header matching `server.py::STATIC_FILES`.
    #[must_use]
    pub const fn content_type(self) -> &'static str {
        match self {
            Self::PreviewHtml | Self::AdminHtml => "text/html; charset=utf-8",
            Self::PreviewCss => "text/css; charset=utf-8",
            Self::PreviewJs | Self::AdminJs => "text/javascript; charset=utf-8",
        }
    }

    /// Compile-time embedded bytes for this asset.
    #[must_use]
    pub const fn embedded_bytes(self) -> &'static [u8] {
        match self {
            Self::PreviewHtml => EMBEDDED_PREVIEW_HTML,
            Self::PreviewCss => EMBEDDED_PREVIEW_CSS,
            Self::PreviewJs => EMBEDDED_PREVIEW_JS,
            Self::AdminHtml => EMBEDDED_ADMIN_HTML,
            Self::AdminJs => EMBEDDED_ADMIN_JS,
        }
    }
}

/// Maps an exact HTTP request path to one of the seven allowlisted static UI routes (`server.py` parity).
#[must_use]
pub fn resolve_static_route(path: &str) -> Option<StaticAssetId> {
    match path {
        "/" | "/preview" | "/preview.html" => Some(StaticAssetId::PreviewHtml),
        "/static/preview.css" => Some(StaticAssetId::PreviewCss),
        "/static/preview.js" => Some(StaticAssetId::PreviewJs),
        "/admin" => Some(StaticAssetId::AdminHtml),
        "/static/admin.js" => Some(StaticAssetId::AdminJs),
        _ => None,
    }
}

/// Source strategy for serving the five static 4SEAS UI assets.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum StaticAssetSource {
    /// Serve zero-copy `'static` bytes embedded at compile time (default single-binary mode).
    #[default]
    Embedded,
    /// Serve from a local directory (`--static-dir <DIR>`), restricted to [`StaticAssetId::filename`]
    /// and rejecting symbolic links on target files.
    OverrideDir(PathBuf),
}

impl StaticAssetSource {
    /// Loads the bytes for `asset`, returning zero-copy `Cow::Borrowed` in `Embedded` mode or
    /// validated `Cow::Owned` in `OverrideDir` mode.
    ///
    /// # Errors
    /// Returns [`HttpError::StaticAssetUnavailable`] if `OverrideDir` is active and the target file
    /// is missing, is a symlink/directory, or exceeds `4 MiB`.
    pub fn load_bytes(&self, asset: StaticAssetId) -> Result<Cow<'static, [u8]>, HttpError> {
        match self {
            Self::Embedded => Ok(Cow::Borrowed(asset.embedded_bytes())),
            Self::OverrideDir(dir) => read_override_asset(dir, asset).map(Cow::Owned),
        }
    }
}

fn read_override_asset(dir: &Path, asset: StaticAssetId) -> Result<Vec<u8>, HttpError> {
    const MAX_STATIC_BYTES: u64 = 4 * 1024 * 1024;
    let path = dir.join(asset.filename());
    let meta = fs::symlink_metadata(&path).map_err(|e| HttpError::StaticAssetUnavailable {
        asset: asset.filename(),
        reason: e.to_string(),
    })?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(HttpError::StaticAssetUnavailable {
            asset: asset.filename(),
            reason: "refusing to serve symlink or non-regular file".to_owned(),
        });
    }
    if meta.len() > MAX_STATIC_BYTES {
        return Err(HttpError::StaticAssetUnavailable {
            asset: asset.filename(),
            reason: "static asset exceeds 4 MiB safety cap".to_owned(),
        });
    }
    fs::read(&path).map_err(|e| HttpError::StaticAssetUnavailable {
        asset: asset.filename(),
        reason: e.to_string(),
    })
}
