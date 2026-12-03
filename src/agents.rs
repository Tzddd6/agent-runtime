use crate::Resources;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentState {
    Ready,
    Running,
    Paused,
    Terminated,
}

#[derive(Debug, Clone, Serialize)]
pub struct AgentStatus {
    pub state: AgentState,
    pub active_tasks: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_limit: Option<Resources>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrent: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allocated: Option<Resources>,
}

impl AgentStatus {
    pub(crate) fn can_start(&self, request: Resources) -> bool {
        !matches!(self.state, AgentState::Paused | AgentState::Terminated)
            && self
                .max_concurrent
                .is_none_or(|limit| self.active_tasks < limit)
            && self.allocated.is_none_or(|used| {
                let limit = self.resource_limit.expect("configured resource limit");
                request.fits(limit.subtract(used))
            })
    }
}

#[derive(Clone, Default)]
pub struct AgentRegistry(Arc<Mutex<BTreeMap<String, AgentStatus>>>);

impl AgentRegistry {
    pub fn register(&self, name: &str) {
        self.register_all([name]);
    }

    pub(crate) fn register_all<'a>(&self, names: impl IntoIterator<Item = &'a str>) {
        let mut agents = self.0.lock().expect("agent registry lock");
        for name in names {
            if agents.contains_key(name) {
                continue;
            }
            agents.insert(
                name.to_owned(),
                AgentStatus {
                    state: AgentState::Ready,
                    active_tasks: 0,
                    resource_limit: None,
                    max_concurrent: None,
                    allocated: None,
                },
            );
        }
    }

    pub fn snapshot(&self) -> BTreeMap<String, AgentStatus> {
        self.with_statuses(BTreeMap::clone)
    }

    pub fn state(&self, name: &str) -> Option<AgentState> {
        self.with_statuses(|agents| agents.get(name).map(|agent| agent.state))
    }

    pub(crate) fn with_statuses<T>(
        &self,
        read: impl FnOnce(&BTreeMap<String, AgentStatus>) -> T,
    ) -> T {
        read(&self.0.lock().expect("agent registry lock"))
    }

    pub fn resource_limit(&self, name: &str) -> Option<Resources> {
        self.0
            .lock()
            .expect("agent registry lock")
            .get(name)?
            .resource_limit
    }

    pub(crate) fn discard_idle(&self, name: &str) -> bool {
        let mut agents = self.0.lock().expect("agent registry lock");
        if agents
            .get(name)
            .is_some_and(|agent| agent.active_tasks != 0 || agent.max_concurrent.is_some())
        {
            return false;
        }
        agents.remove(name);
        true
    }

    pub fn set_resource_limit(
        &self,
        name: &str,
        limit: Resources,
    ) -> std::result::Result<(), &'static str> {
        self.configure(name, limit, None)
    }

    pub fn set_app_limits(
        &self,
        name: &str,
        limit: Resources,
        max_concurrent: usize,
    ) -> std::result::Result<(), &'static str> {
        if max_concurrent == 0 {
            return Err("invalid Agent concurrency limit");
        }
        self.configure(name, limit, Some(max_concurrent))
    }

    fn configure(
        &self,
        name: &str,
        mut limit: Resources,
        max_concurrent: Option<usize>,
    ) -> std::result::Result<(), &'static str> {
        let mut agents = self.0.lock().expect("agent registry lock");
        let agent = agents.get_mut(name).ok_or("agent not found")?;
        let max_concurrent = match (agent.max_concurrent, max_concurrent) {
            (Some(existing), Some(requested)) => Some(existing.min(requested)),
            (existing, requested) => existing.or(requested),
        };
        if max_concurrent.is_some()
            && let Some(existing) = agent.resource_limit
        {
            limit = existing.min(limit);
        }
        if agent.resource_limit == Some(limit)
            && agent.max_concurrent == max_concurrent
            && !matches!(agent.state, AgentState::Paused | AgentState::Terminated)
        {
            return Ok(());
        }
        if agent.state != AgentState::Ready || agent.active_tasks != 0 {
            return Err("agent has active work or admission is closed");
        }
        agent.resource_limit = Some(limit);
        agent.max_concurrent = max_concurrent;
        agent.allocated = max_concurrent.map(|_| Resources::default());
        Ok(())
    }
    pub fn control(
        &self,
        name: &str,
        operation: &str,
    ) -> std::result::Result<AgentStatus, &'static str> {
        let mut agents = self.0.lock().expect("agent registry lock");
        let agent = agents.get_mut(name).ok_or("agent not found")?;
        if agent.state == AgentState::Terminated {
            return if operation == "terminate" {
                Ok(agent.clone())
            } else {
                Err("agent is terminated")
            };
        }
        agent.state = match operation {
            "pause" => AgentState::Paused,
            "resume" => {
                if agent.active_tasks == 0 {
                    AgentState::Ready
                } else {
                    AgentState::Running
                }
            }
            "terminate" => AgentState::Terminated,
            _ => return Err("invalid operation"),
        };
        Ok(agent.clone())
    }
    pub fn try_start(&self, name: &str) -> Option<AgentLease> {
        self.try_start_with_resources(name, Resources::default())
    }

    pub fn app_resource_limit(&self, name: &str) -> Option<Resources> {
        let agents = self.0.lock().expect("agent registry lock");
        let agent = agents.get(name)?;
        agent.max_concurrent.and(agent.resource_limit)
    }

    pub fn try_start_with_resources(&self, name: &str, request: Resources) -> Option<AgentLease> {
        let mut agents = self.0.lock().expect("agent registry lock");
        let agent = agents.get_mut(name)?;
        if !agent.can_start(request) {
            return None;
        }
        if let Some(allocated) = &mut agent.allocated {
            *allocated = allocated.add(request);
        }
        agent.active_tasks += 1;
        agent.state = AgentState::Running;
        Some(AgentLease {
            registry: self.clone(),
            name: name.to_owned(),
            resources: request,
        })
    }
}
pub struct AgentLease {
    registry: AgentRegistry,
    name: String,
    resources: Resources,
}
impl Drop for AgentLease {
    fn drop(&mut self) {
        let mut agents = self.registry.0.lock().expect("agent registry lock");
        if let Some(agent) = agents.get_mut(&self.name) {
            agent.active_tasks -= 1;
            if let Some(allocated) = &mut agent.allocated {
                *allocated = allocated.subtract(self.resources);
            }
            if agent.active_tasks == 0 && agent.state == AgentState::Running {
                agent.state = AgentState::Ready;
            }
        }
    }
}
