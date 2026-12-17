//! Lock-guarded, hot-swappable [`NodeConfig`] snapshot handle shared between the background
//! supervisor (writer of new revisions) and northbound query services (readers).

use std::sync::{Arc, RwLock};

use crate::config_model::NodeConfig;

/// Cloneable handle to the currently effective [`NodeConfig`].
///
/// ## Invariants
/// - Readers always observe one complete, previously validated configuration (never a partial mix):
///   the inner value is an immutable `Arc<NodeConfig>` swapped atomically under a write lock.
/// - A poisoned lock never panics or blocks reads; the last successfully stored snapshot is served.
#[derive(Clone)]
pub struct SharedNodeConfig {
    inner: Arc<RwLock<Arc<NodeConfig>>>,
}

impl std::fmt::Debug for SharedNodeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedNodeConfig").finish_non_exhaustive()
    }
}

impl SharedNodeConfig {
    /// Wraps an initial validated configuration.
    #[must_use]
    pub fn new(initial: NodeConfig) -> Self {
        Self::from_arc(Arc::new(initial))
    }

    /// Wraps an already shared validated configuration.
    #[must_use]
    pub fn from_arc(initial: Arc<NodeConfig>) -> Self {
        Self {
            inner: Arc::new(RwLock::new(initial)),
        }
    }

    /// Returns the currently effective configuration snapshot.
    #[must_use]
    pub fn snapshot(&self) -> Arc<NodeConfig> {
        match self.inner.read() {
            Ok(guard) => Arc::clone(&guard),
            Err(poisoned) => Arc::clone(&poisoned.into_inner()),
        }
    }

    /// Atomically replaces the effective configuration with a newly validated revision.
    pub fn replace(&self, next: Arc<NodeConfig>) {
        match self.inner.write() {
            Ok(mut guard) => *guard = next,
            Err(poisoned) => *poisoned.into_inner() = next,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::SharedNodeConfig;
    use crate::config_model::NodeConfig;
    use crate::error::CoreError;

    #[test]
    fn shared_config_snapshot_reflects_atomic_replacement() -> Result<(), CoreError> {
        let initial = NodeConfig::from_json_value(&json!({"room_name_zh": "睡眠房"}), false)?;
        let shared = SharedNodeConfig::new(initial);
        let reader_view = shared.clone();
        assert_eq!(reader_view.snapshot().room_name_zh.as_str(), "睡眠房");

        let next = NodeConfig::from_json_value(&json!({"room_name_zh": "主卧"}), false)?;
        shared.replace(Arc::new(next));
        assert_eq!(reader_view.snapshot().room_name_zh.as_str(), "主卧");
        Ok(())
    }
}
