//! An explicit single-tenant NN experiment. No request can select a quota or
//! mint a fresh account by changing a label, retrying, or entering round two.
use aios_scheduler::drf::DRFAdmissionController;
use serde_json::Value;
use std::ffi::OsStr;

const AGENT: &str = "order_service_patcher_agent";

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub(super) enum OrderBudget {
    #[default]
    Standard,
    Capacity121,
}

impl OrderBudget {
    pub fn parse(value: Option<&OsStr>, online_evaluator: bool) -> Result<Self, &'static str> {
        match value {
            None => Ok(Self::Standard),
            Some(s) if s == "121" && online_evaluator => Ok(Self::Capacity121),
            _ => Err("AIOS_NN_ORDER_MAX_CALLS requires 121 and delegated online engineering"),
        }
    }

    pub fn register(self, budgets: &DRFAdmissionController) {
        if self == Self::Capacity121 {
            // Register once, before the scheduler starts. The usual DRF lock,
            // global limits, per-job caps and reservation settlement still apply.
            budgets.register_agent(AGENT, 4, 121, 200_000, None);
        }
    }

    pub fn reserved(self, name: &str) -> bool {
        self == Self::Capacity121 && name == AGENT
    }

    pub fn allows_order(self, request: &Value) -> bool {
        self == Self::Standard
            || (request["tenant_id"] == "default" && request["project"].is_string())
    }

    pub fn allows_profile(self, method: &str, body: &Value) -> bool {
        self == Self::Standard
            || match method {
                "profiles" => true,
                "save" => {
                    body["id"] == "local-mock"
                        && body["provider"] == "vllm"
                        && body["base_url"] == "http://127.0.0.1:8000/v1"
                        && body["model"] == "deepseek-chat"
                        && body["key"] == "offline-only-test-id"
                }
                "select" | "remove" => body["id"] == "local-mock",
                _ => false,
            }
    }
}

#[cfg(test)]
mod tests {
    use super::{OrderBudget::*, *};
    use serde_json::json;

    #[test]
    fn capacity_scope_is_opt_in_and_cannot_be_claimed_by_rpc() {
        assert_eq!(OrderBudget::parse(None, true), Ok(Standard));
        assert_eq!(
            OrderBudget::parse(Some(OsStr::new("121")), true),
            Ok(Capacity121)
        );
        assert!(OrderBudget::parse(Some(OsStr::new("121")), false).is_err());
        for bad in ["", "0", "100", "122", "121 "] {
            assert!(OrderBudget::parse(Some(OsStr::new(bad)), true).is_err());
        }
        assert!(Standard.allows_order(&json!({})) && !Standard.reserved(AGENT));
        assert!(Capacity121.allows_order(&json!({"tenant_id":"default","project":"order_service"})));
        for tenant in [json!(null), json!(12), json!("tenant2"), json!("")] {
            assert!(
                !Capacity121.allows_order(&json!({"tenant_id":tenant,"project":"order_service"}))
            );
        }
        assert!(!Capacity121.allows_order(&json!({"tenant_id":"default"})));
        assert!(Capacity121.reserved(AGENT) && !Capacity121.reserved("pricing_patcher_agent"));
        let mut profile = json!({"id":"local-mock", "provider":"vllm",
            "base_url":"http://127.0.0.1:8000/v1", "model":"deepseek-chat",
            "key":"offline-only-test-id"});
        assert!(Capacity121.allows_profile("save", &profile));
        profile["base_url"] = json!("https://example.invalid");
        assert!(!Capacity121.allows_profile("save", &profile));
        assert!(!Capacity121.allows_profile("select", &json!({"id":"other"})));
    }

    #[test]
    fn capacity_scope_is_one_atomic_daemon_budget() {
        let make =
            || DRFAdmissionController::new(2000, 512 * 1024 * 1024, 32, 1.0, 1000, 1_000_000);
        let normal = make();
        Standard.register(&normal);
        assert_eq!(normal.get_or_create_agent(AGENT).max_model_calls, 100);
        let budgets = make();
        Capacity121.register(&budgets);
        let initial = budgets.get_or_create_agent(AGENT);
        assert_eq!((initial.max_concurrent, initial.max_tokens), (4, 200_000));
        assert_eq!(
            budgets
                .get_or_create_agent("pricing_patcher_agent")
                .max_model_calls,
            100
        );
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for _ in 0..40 {
                        if let Ok(r) = budgets.reserve_model_call(AGENT, 4096) {
                            r.settle(120, 90);
                        }
                    }
                });
            }
        });
        Capacity121.register(&budgets);
        let before = budgets.snapshot();
        assert_eq!(
            before["global_model_calls"],
            json!({"used":121,"limit":1000})
        );
        assert_eq!(before["agents"][AGENT]["tokens_used"], 121 * 210);
        assert!(budgets.reserve_model_call(AGENT, 1).is_err());
        assert_eq!(before, budgets.snapshot());
    }
}
