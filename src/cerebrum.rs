use crate::{KernelServices, QueryRequest, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{io::Read, time::Duration};

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LlmQuery {
    pub messages: Vec<Value>,
    pub model: Option<String>,
    pub tools: Option<Vec<Value>>,
    pub action_type: String,
    pub temperature: f64,
    pub max_new_tokens: u64,
    pub seed: Option<i64>,
    pub tool_choice: Option<Value>,
    pub response_format: Option<Value>,
    pub stream: bool,
    pub thinking: Option<bool>,
    pub user_id: Option<String>,
}

impl Default for LlmQuery {
    fn default() -> Self {
        Self {
            messages: Vec::new(),
            model: None,
            tools: None,
            action_type: "chat".into(),
            temperature: 0.7,
            max_new_tokens: 1024,
            seed: None,
            tool_choice: None,
            response_format: None,
            stream: false,
            thinking: None,
            user_id: None,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MemoryQuery {
    pub operation_type: String,
    pub params: Map<String, Value>,
    pub user_id: Option<String>,
}

impl Default for MemoryQuery {
    fn default() -> Self {
        Self {
            operation_type: "retrieve_memory".into(),
            params: Map::new(),
            user_id: None,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageQuery {
    pub operation_type: String,
    pub params: Map<String, Value>,
    pub messages: Option<Vec<Value>>,
}

impl Default for StorageQuery {
    fn default() -> Self {
        Self {
            operation_type: "read".into(),
            params: Map::new(),
            messages: None,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ToolCall {
    pub name: String,
    pub parameters: Map<String, Value>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ToolQuery {
    pub tool_calls: Vec<ToolCall>,
    pub resources: Option<crate::Resources>,
    pub execution_timeout: f64,
}

impl Default for ToolQuery {
    fn default() -> Self {
        Self {
            tool_calls: Vec::new(),
            resources: None,
            execution_timeout: 10.0,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "query_type", content = "query_data", rename_all = "lowercase")]
pub enum Query {
    Llm(LlmQuery),
    Memory(MemoryQuery),
    Storage(StorageQuery),
    Tool(ToolQuery),
}

enum Transport<'a> {
    Local(&'a mut KernelServices),
    Rpc(Box<dyn FnMut(QueryRequest) -> Result<Value> + 'a>),
    Http {
        client: reqwest::blocking::Client,
        url: reqwest::Url,
    },
}

pub struct Client<'a> {
    default_user_id: Option<String>,
    transport: Transport<'a>,
}

impl<'a> Client<'a> {
    pub fn local(kernel: &'a mut KernelServices) -> Self {
        Self {
            default_user_id: None,
            transport: Transport::Local(kernel),
        }
    }

    pub fn rpc(call: impl FnMut(QueryRequest) -> Result<Value> + 'a) -> Self {
        Self {
            default_user_id: None,
            transport: Transport::Rpc(Box::new(call)),
        }
    }

    pub fn remote(base: &str, timeout: Duration) -> Result<Self> {
        let url = reqwest::Url::parse(&format!("{}/query", base.trim_end_matches('/')))?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.query().is_some()
        {
            return Err("invalid kernel endpoint".into());
        }
        let client = reqwest::blocking::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            default_user_id: None,
            transport: Transport::Http { client, url },
        })
    }

    pub fn with_default_user(mut self, user: impl Into<String>) -> Self {
        self.default_user_id = Some(user.into());
        self
    }

    pub fn query(&mut self, agent: &str, query: Query, user: Option<&str>) -> Result<Value> {
        let payload = serde_json::to_value(query)?;
        let query_data = payload["query_data"].clone();
        let user_id = query_data["user_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .or(user)
            .or(self.default_user_id.as_deref())
            .map(str::to_owned);
        let request = QueryRequest {
            agent_name: Some(agent.into()),
            user_id,
            query_data,
            query_type: payload["query_type"]
                .as_str()
                .ok_or("unknown syscall type")?
                .into(),
        };
        match &mut self.transport {
            Transport::Local(kernel) => Ok(kernel.query(request)),
            Transport::Rpc(call) => call(request),
            Transport::Http { client, url } => {
                const LIMIT: u64 = 16 * 1024 * 1024;
                let mut body = Vec::new();
                client
                    .post(url.clone())
                    .json(&request)
                    .send()?
                    .error_for_status()?
                    .take(LIMIT + 1)
                    .read_to_end(&mut body)?;
                if body.len() as u64 > LIMIT {
                    return Err("kernel response exceeds limit".into());
                }
                Ok(serde_json::from_slice(&body)?)
            }
        }
    }

    pub fn call_tool(
        &mut self,
        agent: &str,
        name: &str,
        parameters: Map<String, Value>,
    ) -> Result<Value> {
        self.query(
            agent,
            Query::Tool(ToolQuery {
                tool_calls: vec![ToolCall {
                    name: name.into(),
                    parameters,
                }],
                ..ToolQuery::default()
            }),
            None,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn typed_tool_query_works_locally_and_preserves_rpc_shape() {
        let mut kernel = KernelServices::open(None).unwrap();
        let mut client = Client::local(&mut kernel);
        let params = Map::from_iter([("text".into(), json!("one two"))]);
        let result = client.call_tool("sdk", "text.stats", params).unwrap();
        assert_eq!(result["response"]["response_message"]["words"], 2);
        let mut client =
            Client::rpc(|request| Ok(serde_json::to_value(request)?)).with_default_user("owner");
        let result = client
            .query("sdk", Query::Llm(LlmQuery::default()), None)
            .unwrap();
        assert_eq!(result["query_type"], "llm");
        assert_eq!(result["user_id"], "owner");
        assert_eq!(result["query_data"]["max_new_tokens"], 1024);
    }
}
