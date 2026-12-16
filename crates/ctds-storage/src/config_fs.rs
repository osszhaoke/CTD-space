//! Symlink-safe (`O_NOFOLLOW`), atomic `0600`-enforced runtime configuration persistence (`config.json`).
//!
//! ## Security Upgrades over Legacy `config.py`
//! 1. **Born-`0600` Temp File**: Sibling temporary files are created with `create_new(true)`,
//!    `mode(0o600)`, and `O_NOFOLLOW` *before* any credential byte is written, closing the
//!    world-readable `umask` race window in legacy `tmp.write_text(...)`.
//! 2. **Fail-Closed Permission Enforcement**: Unlike legacy `except OSError: pass` around `os.chmod`,
//!    any failure to apply or post-verify `(st_mode & 0o777) == 0o600` returns
//!    [`StorageError::InsecurePermissions`].
//! 3. **Symlink Rejection**: Both reads and writes check `symlink_metadata` and pass `O_NOFOLLOW`,
//!    preventing local symlink redirection attacks.

use std::fs::{self, DirBuilder, OpenOptions, Permissions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use ctds_core::NodeConfig;
use ctds_ledger::parse_strict_json;
use serde_json::{json, Value};

use crate::error::StorageError;

/// Maximum permitted byte size of `config.json` (`256 KiB`).
pub const MAX_CONFIG_FILE_BYTES: u64 = 256 * 1024;

/// Default template JSON written by [`init_default_config_file`] (`SYNTHETIC` + `READY`, zero secrets).
#[must_use]
pub fn default_config_template_json() -> Value {
    json!({
        "room_id": "demo-room-01",
        "room_name_zh": "睡眠房",
        "db_path": "var/ctds-c01/ctds_c01.sqlite3",
        "listen_port": 8765,
        "poll_interval_s": 60,
        "timeout_s": 5,
        "retries": 2,
        "max_backoff_s": 300,
        "stale_after_s": 180,
        "source": {
            "source_id": "ag-room-01",
            "mode": "SYNTHETIC",
            "base_url": null,
            "binding_revision": 1
        },
        "eight_sleep": {
            "source_id": "pod-room-01",
            "mode": "READY",
            "side": "solo",
            "timezone": "Asia/Shanghai",
            "binding_revision": 1,
            "stale_after_s": 360
        }
    })
}

/// Reads and parses a raw `config.json` [`Value`] from `path` with symlink rejection, bounded size,
/// and duplicate-key rejection.
///
/// # Errors
/// Returns [`StorageError`] if `path` is missing, is a symlink/non-regular file, exceeds `256 KiB`,
/// or contains invalid/duplicate-key JSON.
pub fn load_config_json_from_path(path: impl AsRef<Path>) -> Result<Value, StorageError> {
    let p = path.as_ref();
    let meta = fs::symlink_metadata(p).map_err(|source| StorageError::Io {
        path: p.to_path_buf(),
        source,
    })?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(StorageError::SymlinkOrSpecialFileRejected {
            path: p.to_path_buf(),
        });
    }
    if meta.len() > MAX_CONFIG_FILE_BYTES {
        return Err(StorageError::ConfigFileTooLarge {
            path: p.to_path_buf(),
            actual: meta.len(),
            limit: MAX_CONFIG_FILE_BYTES,
        });
    }

    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(p)
        .map_err(|source| StorageError::Io {
            path: p.to_path_buf(),
            source,
        })?;

    let cap = usize::try_from(MAX_CONFIG_FILE_BYTES).unwrap_or(262_144);
    let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(1024));
    file.take(MAX_CONFIG_FILE_BYTES + 1)
        .read_to_end(&mut buf)
        .map_err(|source| StorageError::Io {
            path: p.to_path_buf(),
            source,
        })?;
    if buf.len() as u64 > MAX_CONFIG_FILE_BYTES {
        return Err(StorageError::ConfigFileTooLarge {
            path: p.to_path_buf(),
            actual: buf.len() as u64,
            limit: MAX_CONFIG_FILE_BYTES,
        });
    }

    Ok(parse_strict_json(&buf, cap)?)
}

/// Loads, strict-parses, and validates a [`NodeConfig`] from `path` (or returns
/// [`NodeConfig::default_synthetic`] if `path` does not exist when `allow_missing_default` is `true`).
///
/// # Errors
/// Returns [`StorageError`] on symlink/IO/JSON/schema validation failure.
pub fn load_node_config_from_path(
    path: impl AsRef<Path>,
    sandbox_mode: bool,
    allow_missing_default: bool,
) -> Result<NodeConfig, StorageError> {
    let p = path.as_ref();
    match fs::symlink_metadata(p) {
        Ok(_) => {
            let raw_val = load_config_json_from_path(p)?;
            Ok(NodeConfig::from_json_value(&raw_val, sandbox_mode)?)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound && allow_missing_default => {
            Ok(NodeConfig::default_synthetic()?)
        }
        Err(source) => Err(StorageError::Io {
            path: p.to_path_buf(),
            source,
        }),
    }
}

/// Atomically writes `doc` to `path` with born-`0600` permissions, `fsync`, atomic rename,
/// and mandatory post-write `0600` verification.
///
/// Validates `doc` against [`NodeConfig::from_json_value`] prior to touching disk so an invalid
/// configuration can never corrupt an existing `config.json`.
///
/// # Errors
/// Returns [`StorageError`] if `doc` fails schema validation, `path` is a symlink, or `0600`
/// permissions cannot be enforced and verified.
pub fn save_config_json_atomic(
    path: impl AsRef<Path>,
    doc: &Value,
    sandbox_mode: bool,
) -> Result<(), StorageError> {
    // Pre-validate schema before writing to disk
    let _validated = NodeConfig::from_json_value(doc, sandbox_mode)?;

    let p = path.as_ref();
    if let Ok(existing_meta) = fs::symlink_metadata(p) {
        if existing_meta.file_type().is_symlink() || !existing_meta.file_type().is_file() {
            return Err(StorageError::SymlinkOrSpecialFileRejected {
                path: p.to_path_buf(),
            });
        }
    }

    if let Some(parent) = p.parent() {
        if !parent.as_os_str().is_empty() && !parent.exists() {
            let mut builder = DirBuilder::new();
            builder.recursive(true).mode(0o700);
            builder.create(parent).map_err(|source| StorageError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }
    }

    let mut payload = serde_json::to_vec_pretty(doc)
        .map_err(|e| ctds_ledger::LedgerError::InvalidJson(e.to_string()))?;
    payload.push(b'\n');

    let file_name = p
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config.json");
    let pid = std::process::id();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());

    let mut created_tmp = None;
    for attempt in 0_u32..16_u32 {
        let candidate = p.with_file_name(format!(".{file_name}.tmp.{pid}.{nanos}.{attempt}"));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&candidate)
        {
            Ok(f) => {
                created_tmp = Some((candidate, f));
                break;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(source) => {
                return Err(StorageError::Io {
                    path: candidate,
                    source,
                });
            }
        }
    }

    let Some((tmp_path, mut tmp_file)) = created_tmp else {
        return Err(StorageError::Io {
            path: p.to_path_buf(),
            source: std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "exhausted atomic temp file slots",
            ),
        });
    };

    let write_result = (|| -> Result<(), StorageError> {
        fs::set_permissions(&tmp_path, Permissions::from_mode(0o600)).map_err(|source| {
            StorageError::Io {
                path: tmp_path.clone(),
                source,
            }
        })?;
        tmp_file
            .write_all(&payload)
            .map_err(|source| StorageError::Io {
                path: tmp_path.clone(),
                source,
            })?;
        tmp_file.sync_all().map_err(|source| StorageError::Io {
            path: tmp_path.clone(),
            source,
        })?;
        drop(tmp_file);

        fs::rename(&tmp_path, p).map_err(|source| StorageError::Io {
            path: p.to_path_buf(),
            source,
        })?;
        enforce_and_verify_0600(p)?;
        Ok(())
    })();

    if write_result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_result
}

/// Creates a default `0600` `config.json` at `path` if missing (or overwrites if `force == true`).
///
/// Returns `Ok(true)` if a new template was written, or `Ok(false)` if an existing regular file
/// was preserved (while still tightening & verifying its permissions to `0600`).
///
/// # Errors
/// Returns [`StorageError`] if `path` is a symlink or `0600` permissions cannot be verified.
pub fn init_default_config_file(path: impl AsRef<Path>, force: bool) -> Result<bool, StorageError> {
    let p = path.as_ref();
    match fs::symlink_metadata(p) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(StorageError::SymlinkOrSpecialFileRejected {
                    path: p.to_path_buf(),
                });
            }
            if !force {
                enforce_and_verify_0600(p)?;
                return Ok(false);
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(StorageError::Io {
                path: p.to_path_buf(),
                source,
            });
        }
    }

    let template = default_config_template_json();
    save_config_json_atomic(p, &template, false)?;
    Ok(true)
}

/// Applies `chmod 0600` and verifies via `symlink_metadata` that `path` is a regular file with
/// exact permission bits `0o600`.
///
/// # Errors
/// Returns [`StorageError::SymlinkOrSpecialFileRejected`] or [`StorageError::InsecurePermissions`].
pub fn enforce_and_verify_0600(path: impl AsRef<Path>) -> Result<(), StorageError> {
    let p = path.as_ref();
    let pre_meta = fs::symlink_metadata(p).map_err(|source| StorageError::Io {
        path: p.to_path_buf(),
        source,
    })?;
    if pre_meta.file_type().is_symlink() || !pre_meta.file_type().is_file() {
        return Err(StorageError::SymlinkOrSpecialFileRejected {
            path: p.to_path_buf(),
        });
    }

    fs::set_permissions(p, Permissions::from_mode(0o600)).map_err(|source| StorageError::Io {
        path: p.to_path_buf(),
        source,
    })?;

    let post_meta = fs::symlink_metadata(p).map_err(|source| StorageError::Io {
        path: p.to_path_buf(),
        source,
    })?;
    if post_meta.file_type().is_symlink() || !post_meta.file_type().is_file() {
        return Err(StorageError::SymlinkOrSpecialFileRejected {
            path: p.to_path_buf(),
        });
    }
    let actual_mode = post_meta.permissions().mode() & 0o777;
    if actual_mode != 0o600 {
        return Err(StorageError::InsecurePermissions {
            path: p.to_path_buf(),
            actual_mode,
        });
    }
    Ok(())
}
