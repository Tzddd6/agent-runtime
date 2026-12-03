use crate::{KernelServices, QueryRequest, Resources, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ResourceQuota {
    #[serde(flatten)]
    pub resources: Resources,
    pub max_concurrent: usize,
    pub max_model_calls: u64,
    pub max_tokens: u64,
}

impl Default for ResourceQuota {
    fn default() -> Self {
        Self {
            resources: Resources {
                cpu_milli: 500,
                memory_bytes: 128 * 1024 * 1024,
                pids: 8,
            },
            max_concurrent: 2,
            max_model_calls: 20,
            max_tokens: 50_000,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub app_id: String,
    pub name: String,
    pub version: String,
    pub author: String,
    pub description: String,
    pub required_syscalls: Vec<String>,
    pub allowed_tools: Option<Vec<String>>,
    pub resource_quota: ResourceQuota,
}

type Entry = dyn Fn(&mut ScopedClient<'_>, &Value) -> Result<Value> + Send + Sync;

struct Package {
    manifest: Manifest,
    entry: Box<Entry>,
}

#[derive(Default)]
pub struct AgentHub {
    apps: BTreeMap<String, BTreeMap<String, Package>>,
}

pub struct ScopedClient<'a> {
    manifest: &'a Manifest,
    kernel: &'a mut KernelServices,
    user: &'a str,
}

impl ScopedClient<'_> {
    pub fn query(&mut self, kind: &str, mut data: Value) -> Result<Value> {
        if !self
            .manifest
            .required_syscalls
            .iter()
            .any(|allowed| allowed == kind)
        {
            return Err("syscall is not allowed by the Agent app manifest".into());
        }
        if kind == "tool"
            && let Some(allowed) = &self.manifest.allowed_tools
        {
            let calls = data["tool_calls"]
                .as_array()
                .ok_or("tool_calls must be an array")?;
            if calls
                .iter()
                .any(|call| !allowed.iter().any(|name| call["name"] == name.as_str()))
            {
                return Err("tool is not allowed by the Agent app manifest".into());
            }
        }
        if let Some(query) = data.as_object_mut() {
            query.remove("user_id");
        }
        Ok(self.kernel.query(QueryRequest {
            agent_name: Some(self.manifest.app_id.clone()),
            query_type: kind.into(),
            query_data: data,
            user_id: Some(self.user.into()),
        }))
    }
}

impl AgentHub {
    pub fn builtin() -> Result<Self> {
        let mut hub = Self::default();
        for (id, name, description, families, tools, resources, concurrency, calls, tokens) in [
            (
                "code_auditor",
                "工程审计与修复代理",
                "受控代码定位、补丁生成和测试验证。",
                &["llm", "storage", "tool"][..],
                None,
                Resources {
                    cpu_milli: 500,
                    memory_bytes: 128 * 1024 * 1024,
                    pids: 8,
                },
                2,
                20,
                50_000,
            ),
            (
                "memory_curator",
                "A-Mem 卡片盒记忆整理代理",
                "提取标签、建立双向链接并演化邻居摘要。",
                &["memory", "llm"][..],
                None,
                Resources {
                    cpu_milli: 250,
                    memory_bytes: 64 * 1024 * 1024,
                    pids: 4,
                },
                2,
                10,
                20_000,
            ),
            (
                "lsfs_navigator",
                "LSFS 自然语言文件助手",
                "通过自然语言执行文件指令。",
                &["storage"][..],
                None,
                Resources {
                    cpu_milli: 250,
                    memory_bytes: 64 * 1024 * 1024,
                    pids: 4,
                },
                2,
                0,
                0,
            ),
            (
                "litecua_operator",
                "LiteCUA 桌面操作代理",
                "操作模拟桌面、无障碍树和快照。",
                &["tool", "memory"][..],
                Some(
                    &[
                        "litecua/observe",
                        "litecua/click",
                        "litecua/type",
                        "litecua/hotkey",
                        "litecua/snapshot",
                    ][..],
                ),
                Resources {
                    cpu_milli: 500,
                    memory_bytes: 128 * 1024 * 1024,
                    pids: 6,
                },
                1,
                10,
                20_000,
            ),
        ] {
            let app_id = format!("aios/{id}");
            let manifest = Manifest {
                app_id: app_id.clone(),
                name: name.into(),
                version: "1.0.0".into(),
                author: "aios-core".into(),
                description: description.into(),
                required_syscalls: families.iter().map(|s| (*s).into()).collect(),
                allowed_tools: tools.map(|tools| tools.iter().map(|s| (*s).into()).collect()),
                resource_quota: ResourceQuota {
                    resources,
                    max_concurrent: concurrency,
                    max_model_calls: calls,
                    max_tokens: tokens,
                },
            };
            hub.publish(manifest, move |_, params| {
                Ok(json!({"app_id":app_id,"status":"ready","params":params}))
            })?;
        }
        Ok(hub)
    }

    pub fn publish(
        &mut self,
        manifest: Manifest,
        entry: impl Fn(&mut ScopedClient<'_>, &Value) -> Result<Value> + Send + Sync + 'static,
    ) -> Result<Value> {
        if manifest.app_id.is_empty()
            || manifest.app_id.len() > 128
            || manifest.version.is_empty()
            || manifest.resource_quota.max_concurrent == 0
        {
            return Err("invalid Agent app manifest".into());
        }
        let result =
            json!({"app_id":manifest.app_id,"version":manifest.version,"status":"published"});
        self.apps
            .entry(manifest.app_id.clone())
            .or_default()
            .insert(
                manifest.version.clone(),
                Package {
                    manifest,
                    entry: Box::new(entry),
                },
            );
        Ok(result)
    }

    pub fn discover(&self, keyword: &str) -> Vec<Manifest> {
        let keyword = keyword.trim().to_lowercase();
        self.apps
            .values()
            .filter_map(|versions| versions.last_key_value().map(|(_, pkg)| &pkg.manifest))
            .filter(|m| {
                format!("{} {} {}", m.app_id, m.name, m.description)
                    .to_lowercase()
                    .contains(&keyword)
            })
            .cloned()
            .collect()
    }

    fn package(&self, app: &str, version: Option<&str>) -> Result<&Package> {
        let versions = self.apps.get(app).ok_or("Agent app not found")?;
        if let Some(version) = version {
            versions
                .get(version)
                .ok_or_else(|| "Agent app version not found".into())
        } else {
            versions
                .last_key_value()
                .map(|(_, pkg)| pkg)
                .ok_or_else(|| "Agent app not found".into())
        }
    }

    pub fn load(&self, app: &str, version: Option<&str>) -> Result<&Manifest> {
        Ok(&self.package(app, version)?.manifest)
    }

    pub fn run(
        &self,
        app: &str,
        version: Option<&str>,
        user: &str,
        kernel: &mut KernelServices,
        input: &Value,
    ) -> Result<Value> {
        let pkg = self.package(app, version)?;
        kernel.register_agent_app(app, &pkg.manifest.resource_quota)?;
        let mut client = ScopedClient {
            manifest: &pkg.manifest,
            kernel,
            user,
        };
        let output = (pkg.entry)(&mut client, input)?;
        Ok(
            json!({"app_id":pkg.manifest.app_id,"version":pkg.manifest.version,"output":output,
            "resource_quota":pkg.manifest.resource_quota,"acb_snapshot":kernel.agent_status(app)}),
        )
    }
}
