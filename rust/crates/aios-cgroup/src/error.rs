//! Cgroup/Job-Object error type shared by the manager and telemetry. OWNER: cgroup-linux
//!
//! Every degradation is explicit. A caller that asked for kernel-enforced
//! isolation and received something weaker observes
//! [`CgroupError::DelegationInvalid`] (fail-closed) instead of a silent
//! downgrade; counters that could not be read are simply absent from
//! `ResourceUsage` because the Python R6.2.1 receipts use the same "missing is
//! fine, present must be real" convention.

use std::path::PathBuf;

/// Errors raised by the resource-isolation layer.
#[derive(Debug, thiserror::Error)]
pub enum CgroupError {
    /// The delegated cgroup root (or another requested delegation) is invalid
    /// and strict fail-closed mode refuses to continue.
    #[error("delegated cgroup root is invalid: {0}")]
    DelegationInvalid(String),

    /// A cgroup control file or directory operation failed.
    #[error("cgroup io failure at {path}: {source}")]
    Io {
        /// Path of the control file/directory that failed.
        path: PathBuf,
        /// Underlying operating-system error.
        #[source]
        source: std::io::Error,
    },

    /// The attempt group still contained live processes when the reclamation
    /// deadline expired.
    #[error("cgroup {path} still populated after {timeout_ms} ms")]
    ReclaimTimeout {
        /// Group that never became empty.
        path: PathBuf,
        /// Timeout that expired, in milliseconds.
        timeout_ms: u64,
    },

    /// The requested operation cannot be honoured on this platform.
    #[error("unsupported on this platform: {0}")]
    Unsupported(String),

    /// Resource limits failed validation.
    #[error("invalid resource limits: {0}")]
    InvalidLimits(String),

    /// Spawning the isolated worker process failed.
    #[error("spawn failure: {0}")]
    Spawn(String),
}

impl CgroupError {
    /// Build an [`CgroupError::Io`] for one control-file operation.
    #[must_use]
    pub fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        CgroupError::Io {
            path: path.into(),
            source,
        }
    }

    /// Build a [`CgroupError::DelegationInvalid`] from an arbitrary message.
    #[must_use]
    pub fn delegation(message: impl Into<String>) -> Self {
        CgroupError::DelegationInvalid(message.into())
    }

    /// Whether this error is the strict-mode "delegation is unusable" signal
    /// that the Python facade must surface as `RuntimeError`.
    #[must_use]
    pub fn is_delegation_invalid(&self) -> bool {
        matches!(self, CgroupError::DelegationInvalid(_))
    }
}

/// Convenient result alias for the crate.
pub type CgroupResult<T> = Result<T, CgroupError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_messages_keep_python_substrings() {
        let invalid = CgroupError::delegation("not under /sys/fs/cgroup");
        assert_eq!(
            invalid.to_string(),
            "delegated cgroup root is invalid: not under /sys/fs/cgroup"
        );
        assert!(invalid.is_delegation_invalid());

        let timeout = CgroupError::ReclaimTimeout {
            path: PathBuf::from("/sys/fs/cgroup/x"),
            timeout_ms: 5000,
        };
        assert_eq!(
            timeout.to_string(),
            "cgroup /sys/fs/cgroup/x still populated after 5000 ms"
        );
        assert!(!timeout.is_delegation_invalid());
    }

    #[test]
    fn io_error_preserves_path_and_source() {
        let err = CgroupError::io(
            "/sys/fs/cgroup/agent_x/cgroup.procs",
            std::io::Error::from_raw_os_error(1),
        );
        assert!(err.to_string().contains("cgroup.procs"));
        assert!(err.to_string().contains("cgroup io failure"));
    }
}
