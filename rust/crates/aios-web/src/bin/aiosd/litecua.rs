//! In-memory LiteCUA virtual desktop & accessibility tree sandbox.

#![deny(unsafe_code)]

use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::time::{SystemTime, UNIX_EPOCH};

const WIDTH: i64 = 1920;
const HEIGHT: i64 = 1080;
const MAX_ACTIONS: usize = 256;
const MAX_SNAPSHOTS: usize = 16;
const MAX_ELEMENT_BYTES: usize = 64 * 1024;

#[derive(Clone)]
struct UiElement {
    element_id: String,
    role: String,
    label: String,
    bbox: [i64; 4],
    focused: bool,
    value: String,
}

impl UiElement {
    fn to_json(&self) -> Value {
        json!({
            "element_id": self.element_id,
            "role": self.role,
            "label": self.label,
            "bbox": self.bbox,
            "focused": self.focused,
            "value": self.value,
        })
    }
}

#[derive(Clone)]
struct VmState {
    active_window: String,
    cursor_x: i64,
    cursor_y: i64,
    clipboard: String,
    a11y_tree: Vec<UiElement>,
    action_log: VecDeque<Value>,
}

impl VmState {
    fn initial() -> Self {
        Self {
            active_window: "AIOS_Code_Workspace".into(),
            cursor_x: 960,
            cursor_y: 540,
            clipboard: String::new(),
            a11y_tree: vec![
                UiElement {
                    element_id: "btn_run_tests".into(),
                    role: "button".into(),
                    label: "Run Unit Tests".into(),
                    bbox: [40, 60, 180, 96],
                    focused: false,
                    value: String::new(),
                },
                UiElement {
                    element_id: "input_search_bar".into(),
                    role: "textbox".into(),
                    label: "Search Files or Symbols".into(),
                    bbox: [220, 60, 680, 96],
                    focused: true,
                    value: String::new(),
                },
                UiElement {
                    element_id: "editor_pane_main".into(),
                    role: "document".into(),
                    label: "kernel/launch.py".into(),
                    bbox: [40, 120, 1600, 980],
                    focused: false,
                    value: "# AIOS Kernel Main Entry\n".into(),
                },
            ],
            action_log: VecDeque::new(),
        }
    }

    fn record(&mut self, action: &Value) {
        if self.action_log.len() == MAX_ACTIONS {
            self.action_log.pop_front();
        }
        self.action_log.push_back(action.clone());
    }

    fn observe_json(&self) -> Value {
        json!({
            "resolution": [WIDTH, HEIGHT],
            "active_window": self.active_window,
            "cursor": {"x": self.cursor_x, "y": self.cursor_y},
            "clipboard": self.clipboard,
            "a11y_tree": self.a11y_tree.iter().map(UiElement::to_json).collect::<Vec<_>>(),
            "action_count": self.action_log.len(),
            "sandbox_mode": "in_memory_a11y_state_machine",
        })
    }
}

pub struct LiteCuaSandbox {
    inner: Mutex<(VmState, HashMap<String, VmState>)>,
}

impl LiteCuaSandbox {
    pub fn new() -> Self {
        let initial = VmState::initial();
        let mut snapshots = HashMap::new();
        snapshots.insert("boot".into(), initial.clone());
        Self {
            inner: Mutex::new((initial, snapshots)),
        }
    }

    pub fn execute(&self, body: &Value) -> Result<Value, String> {
        let action = body
            .get("action")
            .or_else(|| body.get("op"))
            .and_then(Value::as_str)
            .unwrap_or("observe");

        let mut guard = self.inner.lock();
        let (state, snapshots) = &mut *guard;
        let ts = now_secs();

        let result = match action {
            "observe" => state.observe_json(),
            "click_search" => {
                Self::click_locked(state, Some("input_search_bar"), None, None, "left", ts)?
            }
            "click" => {
                let elem = body.get("element_id").and_then(Value::as_str);
                let x = body.get("x").and_then(Value::as_i64);
                let y = body.get("y").and_then(Value::as_i64);
                let btn = body.get("button").and_then(Value::as_str).unwrap_or("left");
                Self::click_locked(state, elem, x, y, btn, ts)?
            }
            "type_query" => {
                let text = body
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("AIOS syscall");
                if text.len() > 500 {
                    return Err("输入文本长度无效".into());
                }
                Self::type_locked(state, text, Some("input_search_bar"), false, ts)?
            }
            "type" | "type_text" => {
                let text = body.get("text").and_then(Value::as_str).unwrap_or("");
                if text.len() > 4096 {
                    return Err("输入文本长度无效".into());
                }
                let elem = body.get("element_id").and_then(Value::as_str);
                let append = body.get("append").and_then(Value::as_bool).unwrap_or(true);
                Self::type_locked(state, text, elem, append, ts)?
            }
            "hotkey_run" => Self::hotkey_locked(state, &["ctrl", "shift", "f"], ts),
            "hotkey" => {
                let keys: Vec<String> = body
                    .get("keys")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(|s| s.to_ascii_lowercase()))
                            .collect()
                    })
                    .unwrap_or_default();
                if keys.is_empty() {
                    return Err("Hotkey requires a non-empty list of key names".into());
                }
                let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
                Self::hotkey_locked(state, &refs, ts)
            }
            "snapshot" => {
                let sub = body
                    .get("snapshot_action")
                    .and_then(Value::as_str)
                    .unwrap_or("save");
                let name = body
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty() && s.len() <= 64)
                    .unwrap_or("checkpoint");
                if sub == "restore" || sub == "rollback" {
                    Self::restore_locked(state, snapshots, name)?
                } else {
                    if snapshots.len() == MAX_SNAPSHOTS && !snapshots.contains_key(name) {
                        return Err("Snapshot capacity reached".into());
                    }
                    snapshots.insert(name.into(), state.clone());
                    json!({"op": "snapshot", "snapshot": name, "saved": true})
                }
            }
            "restore_boot" => Self::restore_locked(state, snapshots, "boot")?,
            "restore" | "rollback" => {
                let name = body
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("boot");
                Self::restore_locked(state, snapshots, name)?
            }
            _ => return Err("不支持的桌面操作".into()),
        };

        Ok(json!({
            "action": action,
            "result": result,
            "state": state.observe_json(),
            "sandbox_mode": "in_memory_a11y_state_machine",
        }))
    }

    fn click_locked(
        state: &mut VmState,
        element_id: Option<&str>,
        x: Option<i64>,
        y: Option<i64>,
        button: &str,
        ts: f64,
    ) -> Result<Value, String> {
        let mut clicked: Option<String> = None;
        if let Some(eid) = element_id {
            for el in &mut state.a11y_tree {
                if el.element_id == eid {
                    el.focused = true;
                    state.cursor_x = (el.bbox[0] + el.bbox[2]) / 2;
                    state.cursor_y = (el.bbox[1] + el.bbox[3]) / 2;
                    clicked = Some(el.element_id.clone());
                } else {
                    el.focused = false;
                }
            }
            if clicked.is_none() {
                return Err(format!("Element '{eid}' not found in accessibility tree"));
            }
        } else if let (Some(px), Some(py)) = (x, y) {
            if !(0..=WIDTH).contains(&px) || !(0..=HEIGHT).contains(&py) {
                return Err(format!("Coordinates ({px}, {py}) outside VM screen bounds"));
            }
            state.cursor_x = px;
            state.cursor_y = py;
            for el in &mut state.a11y_tree {
                if px >= el.bbox[0] && px <= el.bbox[2] && py >= el.bbox[1] && py <= el.bbox[3] {
                    el.focused = true;
                    clicked = Some(el.element_id.clone());
                } else {
                    el.focused = false;
                }
            }
        } else {
            return Err("Click requires either 'element_id' or ('x', 'y') coordinates".into());
        }

        let record = json!({
            "op": "click",
            "button": button,
            "element_id": clicked,
            "cursor": {"x": state.cursor_x, "y": state.cursor_y},
            "timestamp": ts,
        });
        state.record(&record);
        Ok(record)
    }

    fn type_locked(
        state: &mut VmState,
        text: &str,
        element_id: Option<&str>,
        append: bool,
        ts: f64,
    ) -> Result<Value, String> {
        let target = if let Some(eid) = element_id {
            state.a11y_tree.iter_mut().find(|el| el.element_id == eid)
        } else {
            state.a11y_tree.iter_mut().find(|el| el.focused)
        };
        let Some(target) = target else {
            return Err("No focused or specified UI element available for typing".into());
        };
        let existing = if append { target.value.len() } else { 0 };
        if existing.saturating_add(text.len()) > MAX_ELEMENT_BYTES {
            return Err("Element text capacity reached".into());
        }
        if append {
            target.value.push_str(text);
        } else {
            target.value = text.to_owned();
        }
        let record = json!({
            "op": "type",
            "element_id": target.element_id,
            "value": target.value,
            "timestamp": ts,
        });
        state.record(&record);
        Ok(record)
    }

    fn hotkey_locked(state: &mut VmState, keys: &[&str], ts: f64) -> Value {
        let combo = keys.join("+");
        let record = json!({"op": "hotkey", "combo": combo, "timestamp": ts});
        state.record(&record);
        record
    }

    fn restore_locked(
        state: &mut VmState,
        snapshots: &HashMap<String, VmState>,
        name: &str,
    ) -> Result<Value, String> {
        let Some(snap) = snapshots.get(name) else {
            return Err(format!("VM snapshot '{name}' not found"));
        };
        *state = snap.clone();
        Ok(json!({
            "op": "restore",
            "snapshot": name,
            "restored": true,
            "active_window": state.active_window,
        }))
    }
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn litecua_lifecycle_click_type_snapshot_rollback() {
        let vm = LiteCuaSandbox::new();
        let obs = vm.execute(&json!({"action": "observe"})).unwrap();
        assert_eq!(obs["sandbox_mode"], "in_memory_a11y_state_machine");
        assert_eq!(obs["state"]["action_count"], 0);

        let snapped = vm
            .execute(&json!({"action": "snapshot", "name": "clean_pt"}))
            .unwrap();
        assert_eq!(snapped["result"]["saved"], true);

        let typed = vm
            .execute(&json!({"action": "type_query", "text": "drf_admission"}))
            .unwrap();
        assert_eq!(typed["result"]["value"], "drf_admission");
        assert_eq!(typed["state"]["action_count"], 1);

        let rolled = vm
            .execute(&json!({"action": "restore", "name": "clean_pt"}))
            .unwrap();
        assert_eq!(rolled["result"]["restored"], true);
        assert_eq!(rolled["state"]["action_count"], 0);
    }
}
