//! Process dumpability hardening (Linux PR_SET_DUMPABLE=0; no-op elsewhere).

/// Set process non-dumpable on Linux and verify; returns `Some(0)` on Linux if verified.
pub fn enforce_non_dumpable() -> Result<Option<i32>, String> {
    #[cfg(target_os = "linux")]
    {
        use rustix::process::{dumpable_behavior, set_dumpable_behavior, DumpableBehavior};
        set_dumpable_behavior(DumpableBehavior::NotDumpable)
            .map_err(|e| format!("set_dumpable_behavior failed: {e}"))?;
        let current = dumpable_behavior().map_err(|e| format!("dumpable_behavior failed: {e}"))?;
        if current != DumpableBehavior::NotDumpable {
            return Err("process remains dumpable".to_string());
        }
        Ok(Some(0))
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::enforce_non_dumpable;

    #[test]
    fn non_dumpable_matches_platform() {
        let res = enforce_non_dumpable().expect("hardening should succeed");
        #[cfg(target_os = "linux")]
        assert_eq!(res, Some(0));
        #[cfg(not(target_os = "linux"))]
        assert_eq!(res, None);
    }
}
