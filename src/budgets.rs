use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone, Copy)]
struct Limits {
    calls: u64,
    tokens: u64,
}

#[derive(Default)]
struct Usage {
    calls: u64,
    reserved: u64,
    input: u64,
    output: u64,
}

pub(crate) struct ModelBudgets {
    global: Limits,
    total: Usage,
    agent_default: Limits,
    agents: BTreeMap<String, (Limits, Usage)>,
}

fn env(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

impl Default for ModelBudgets {
    fn default() -> Self {
        Self {
            global: Limits {
                calls: env("AIOS_GLOBAL_MODEL_CALLS", 1000),
                tokens: env("AIOS_GLOBAL_MODEL_TOKENS", 2_000_000),
            },
            total: Usage::default(),
            agent_default: Limits {
                calls: env("AIOS_AGENT_MODEL_CALLS", 100),
                tokens: env("AIOS_AGENT_MODEL_TOKENS", 200_000),
            },
            agents: BTreeMap::new(),
        }
    }
}

impl ModelBudgets {
    pub fn discard_agent(&mut self, agent: &str) {
        self.agents.remove(agent);
    }

    pub fn register(&mut self, agent: &str, calls: u64, tokens: u64) {
        self.agents
            .entry(agent.into())
            .or_insert_with(|| (Limits { calls, tokens }, Usage::default()));
    }

    pub fn restrict(&mut self, agent: &str, calls: u64, tokens: u64) {
        self.register(agent, calls, tokens);
        if let Some((limits, _)) = self.agents.get_mut(agent) {
            limits.calls = limits.calls.min(calls);
            limits.tokens = limits.tokens.min(tokens);
        }
    }

    pub fn reserve(&mut self, agent: &str, requested: u64) -> Result<(), &'static str> {
        if self.total.calls >= self.global.calls
            || requested > self.global.tokens.saturating_sub(self.total.reserved)
        {
            return Err("global_model_budget");
        }
        let (limits, usage) = self
            .agents
            .entry(agent.into())
            .or_insert_with(|| (self.agent_default, Usage::default()));
        if usage.calls >= limits.calls || requested > limits.tokens.saturating_sub(usage.reserved) {
            return Err("agent_model_budget");
        }
        self.total.calls += 1;
        self.total.reserved += requested;
        usage.calls += 1;
        usage.reserved += requested;
        Ok(())
    }

    pub fn update_actual(&mut self, agent: &str, input: u64, output: u64) {
        if let Some((_, usage)) = self.agents.get_mut(agent) {
            usage.input = usage.input.saturating_add(input);
            usage.output = usage.output.saturating_add(output);
            self.total.input = self.total.input.saturating_add(input);
            self.total.output = self.total.output.saturating_add(output);
        }
    }

    pub fn snapshot(&self) -> Value {
        let agents: BTreeMap<_,_> = self.agents.iter().map(|(name,(limit,usage))| (name,
            json!({"model_calls_used":usage.calls,"max_model_calls":limit.calls,"tokens_used":usage.reserved,
                "max_tokens":limit.tokens,"input_tokens_used":usage.input,"output_tokens_used":usage.output}))).collect();
        json!({"global_model_calls":{"used":self.total.calls,"limit":self.global.calls},
            "global_output_tokens":{"used":self.total.reserved,"limit":self.global.tokens,"accounting":"reserved_ceiling"},
            "actual_input_tokens":self.total.input,"actual_output_tokens":self.total.output,"agents":agents})
    }
}
