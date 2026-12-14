//! Unified Agent Execution Object (AEO) capability registry and revocation hooks.

use aios_proto::CapabilityHandle;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Optional OS/IPC/Context teardown hook triggered when a capability is revoked.
pub trait CapabilityRevokeHook: Send + Sync {
    fn on_revoke(&self, handle: &CapabilityHandle) -> Result<(), String>;
}

#[derive(Default)]
struct RegistryInner {
    handles: HashMap<String, CapabilityHandle>,
}

/// Thread-safe registry of active and revoked `CapabilityHandle`s.
#[derive(Clone, Default)]
pub struct CapabilityRegistry {
    inner: Arc<Mutex<RegistryInner>>,
    hook: Option<Arc<dyn CapabilityRevokeHook>>,
}

impl CapabilityRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_hook(mut self, hook: Arc<dyn CapabilityRevokeHook>) -> Self {
        self.hook = Some(hook);
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub fn issue(
        &self,
        handle_id: impl Into<String>,
        tenant_id: impl Into<String>,
        epoch: u64,
        agent: impl Into<String>,
        cgroup_path: Option<String>,
        pid: Option<u32>,
        memfd_ids: Vec<String>,
        ipc_token_id: Option<String>,
    ) -> CapabilityHandle {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        let handle = CapabilityHandle {
            handle_id: handle_id.into(),
            tenant_id: tenant_id.into(),
            epoch,
            agent: agent.into(),
            cgroup_path,
            pid,
            memfd_ids,
            ipc_token_id,
            revoked: false,
            created_at: now,
        };
        self.inner
            .lock()
            .handles
            .insert(handle.handle_id.clone(), handle.clone());
        handle
    }

    pub fn update_binding(&self, handle_id: &str, pid: Option<u32>, cgroup_path: Option<String>) {
        if let Some(handle) = self.inner.lock().handles.get_mut(handle_id) {
            if pid.is_some() {
                handle.pid = pid;
            }
            if cgroup_path.is_some() {
                handle.cgroup_path = cgroup_path;
            }
        }
    }

    pub fn get(&self, handle_id: &str) -> Option<CapabilityHandle> {
        self.inner.lock().handles.get(handle_id).cloned()
    }

    pub fn is_active(&self, handle_id: &str) -> bool {
        self.inner
            .lock()
            .handles
            .get(handle_id)
            .is_some_and(|h| !h.revoked)
    }

    pub fn revoke(&self, handle_id: &str) -> Result<Option<CapabilityHandle>, String> {
        let updated = {
            let mut guard = self.inner.lock();
            let Some(handle) = guard.handles.get_mut(handle_id) else {
                return Ok(None);
            };
            if handle.revoked {
                return Ok(Some(handle.clone()));
            }
            handle.revoked = true;
            handle.clone()
        };
        if let Some(hook) = &self.hook {
            hook.on_revoke(&updated)?;
        }
        Ok(Some(updated))
    }

    pub fn revoke_tenant_epoch(
        &self,
        tenant_id: &str,
        max_epoch: u64,
    ) -> Result<Vec<CapabilityHandle>, String> {
        let targets: Vec<String> = {
            let guard = self.inner.lock();
            guard
                .handles
                .values()
                .filter(|h| h.tenant_id == tenant_id && h.epoch <= max_epoch && !h.revoked)
                .map(|h| h.handle_id.clone())
                .collect()
        };
        let mut revoked = Vec::with_capacity(targets.len());
        for id in targets {
            if let Some(handle) = self.revoke(&id)? {
                revoked.push(handle);
            }
        }
        Ok(revoked)
    }

    pub fn list_for_tenant(&self, tenant_id: &str) -> Vec<CapabilityHandle> {
        self.inner
            .lock()
            .handles
            .values()
            .filter(|h| h.tenant_id == tenant_id)
            .cloned()
            .collect()
    }
}
