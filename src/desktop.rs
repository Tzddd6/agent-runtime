use crate::kernel::now;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::HashMap;

const WINDOW: &str = "AIOS_Code_Workspace";

#[derive(Clone, Serialize)]
struct Element {
    element_id: &'static str,
    role: &'static str,
    label: &'static str,
    bbox: [i64; 4],
    focused: bool,
    value: String,
}

#[derive(Clone)]
struct State {
    cursor: [i64; 2],
    elements: [Element; 3],
    action_count: u64,
}

pub(crate) struct Desktop {
    state: State,
    snapshots: HashMap<String, State>,
}

impl Default for Desktop {
    fn default() -> Self {
        let element = |element_id, role, label, bbox, focused, value: &str| Element {
            element_id,
            role,
            label,
            bbox,
            focused,
            value: value.into(),
        };
        let state = State {
            cursor: [960, 540],
            elements: [
                element(
                    "btn_run_tests",
                    "button",
                    "Run Unit Tests",
                    [40, 60, 180, 96],
                    false,
                    "",
                ),
                element(
                    "input_search_bar",
                    "textbox",
                    "Search Files or Symbols",
                    [220, 60, 680, 96],
                    true,
                    "",
                ),
                element(
                    "editor_pane_main",
                    "document",
                    "kernel/launch.py",
                    [40, 120, 1600, 980],
                    false,
                    "# AIOS Kernel Main Entry\n",
                ),
            ],
            action_count: 0,
        };
        Self {
            snapshots: HashMap::from([("boot".into(), state.clone())]),
            state,
        }
    }
}

impl Desktop {
    fn cursor(&self) -> Value {
        json!({"x":self.state.cursor[0],"y":self.state.cursor[1]})
    }

    pub fn observe(&self) -> Value {
        json!({"resolution":[1920,1080],"active_window":WINDOW,"cursor":self.cursor(),
            "a11y_tree":self.state.elements,"action_count":self.state.action_count})
    }

    pub fn execute(&mut self, name: &str, args: &Value) -> Result<Value, &'static str> {
        let result = match name {
            "litecua/observe" => return Ok(self.observe()),
            "litecua/click" => self.click(args)?,
            "litecua/type" => self.type_text(args)?,
            "litecua/hotkey" => {
                let keys = args["keys"]
                    .as_array()
                    .filter(|keys| (1..=16).contains(&keys.len()))
                    .ok_or("Hotkey requires a non-empty list of key names")?;
                let keys = keys
                    .iter()
                    .map(|key| {
                        key.as_str()
                            .filter(|key| key.len() <= 64)
                            .map(str::to_lowercase)
                            .ok_or("invalid hotkey")
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                json!({"op":"hotkey","combo":keys.join("+"),"timestamp":now()})
            }
            "litecua/snapshot" => return self.snapshot(args),
            _ => return Err("unsupported desktop operation"),
        };
        self.state.action_count += 1;
        Ok(result)
    }

    fn click(&mut self, args: &Value) -> Result<Value, &'static str> {
        let (target, cursor) =
            if let Some(id) = args["element_id"].as_str().filter(|id| !id.is_empty()) {
                let target = self
                    .state
                    .elements
                    .iter()
                    .position(|elem| elem.element_id == id)
                    .ok_or("Element not found in accessibility tree")?;
                let [x1, y1, x2, y2] = self.state.elements[target].bbox;
                (Some(target), [(x1 + x2) / 2, (y1 + y2) / 2])
            } else {
                let x = args["x"]
                    .as_i64()
                    .filter(|x| (0..=1920).contains(x))
                    .ok_or("Invalid x coordinate")?;
                let y = args["y"]
                    .as_i64()
                    .filter(|y| (0..=1080).contains(y))
                    .ok_or("Invalid y coordinate")?;
                let target = self.state.elements.iter().position(|elem| {
                    let [x1, y1, x2, y2] = elem.bbox;
                    (x1..=x2).contains(&x) && (y1..=y2).contains(&y)
                });
                (target, [x, y])
            };
        self.state.cursor = cursor;
        for (index, elem) in self.state.elements.iter_mut().enumerate() {
            elem.focused = target == Some(index);
        }
        Ok(
            json!({"op":"click","button":args["button"].as_str().unwrap_or("left"),
            "element_id":target.map(|index| self.state.elements[index].element_id),
            "cursor":self.cursor(),"timestamp":now()}),
        )
    }

    fn type_text(&mut self, args: &Value) -> Result<Value, &'static str> {
        let id = args["element_id"].as_str().filter(|id| !id.is_empty());
        let target = self
            .state
            .elements
            .iter_mut()
            .find(|elem| id.map_or(elem.focused, |id| elem.element_id == id))
            .ok_or("No focused or specified UI element available for typing")?;
        let text = args["text"].as_str().unwrap_or_default();
        let append = args["append"].as_bool().unwrap_or(true);
        let size = if append {
            target.value.len() + text.len()
        } else {
            text.len()
        };
        if size > 1024 * 1024 {
            return Err("desktop element text exceeds 1 MiB");
        }
        if !append {
            target.value.clear();
        }
        target.value.push_str(text);
        Ok(
            json!({"op":"type","element_id":target.element_id,"value":target.value,"timestamp":now()}),
        )
    }

    fn snapshot(&mut self, args: &Value) -> Result<Value, &'static str> {
        if args["action"] == "save" {
            let name = args["name"].as_str().unwrap_or("checkpoint");
            if name == "boot"
                || name.is_empty()
                || name.len() > 128
                || (self.snapshots.len() >= 32 && !self.snapshots.contains_key(name))
            {
                return Err("invalid snapshot name or capacity exceeded");
            }
            self.snapshots.insert(name.into(), self.state.clone());
            Ok(json!({"snapshot":name,"saved":true}))
        } else {
            let name = args["name"].as_str().unwrap_or("boot");
            self.state = self
                .snapshots
                .get(name)
                .ok_or("VM snapshot not found")?
                .clone();
            Ok(json!({"snapshot":name,"restored":true,"active_window":WINDOW}))
        }
    }
}
