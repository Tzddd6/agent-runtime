//! Multi-dimensional OS resource vector used for DRF admission accounting.

use serde::{Deserialize, Serialize};

/// Represents CPU (millicores), memory (bytes), and process/thread slots (PIDs).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceVector {
    pub cpu_milli: u64,
    pub memory_bytes: u64,
    pub pids: u64,
}

impl Default for ResourceVector {
    fn default() -> Self {
        Self {
            cpu_milli: 250,
            memory_bytes: 64 * 1024 * 1024,
            pids: 4,
        }
    }
}

impl ResourceVector {
    /// Creates a new [`ResourceVector`].
    pub const fn new(cpu_milli: u64, memory_bytes: u64, pids: u64) -> Self {
        Self {
            cpu_milli,
            memory_bytes,
            pids,
        }
    }

    /// Returns a zeroed [`ResourceVector`].
    pub const fn zero() -> Self {
        Self {
            cpu_milli: 0,
            memory_bytes: 0,
            pids: 0,
        }
    }

    /// Returns `true` if every dimension of `self` is less than or equal to `limit`.
    pub const fn fits_within(&self, limit: &Self) -> bool {
        self.cpu_milli <= limit.cpu_milli
            && self.memory_bytes <= limit.memory_bytes
            && self.pids <= limit.pids
    }

    /// Checked component-wise addition, returning `None` on overflow.
    pub fn checked_add(&self, rhs: &Self) -> Option<Self> {
        Some(Self {
            cpu_milli: self.cpu_milli.checked_add(rhs.cpu_milli)?,
            memory_bytes: self.memory_bytes.checked_add(rhs.memory_bytes)?,
            pids: self.pids.checked_add(rhs.pids)?,
        })
    }

    /// Saturating component-wise subtraction.
    pub const fn saturating_sub(&self, rhs: &Self) -> Self {
        Self {
            cpu_milli: self.cpu_milli.saturating_sub(rhs.cpu_milli),
            memory_bytes: self.memory_bytes.saturating_sub(rhs.memory_bytes),
            pids: self.pids.saturating_sub(rhs.pids),
        }
    }
}
