use crate::records::{identity, invalid, now, read_json, reject_link, write_json};
use serde_json::{json, Value};
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::fs;
use std::hash::{Hash, Hasher};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::SystemTime;

const LIMIT: usize = 8 * 1024 * 1024;
const MODES: &[&str] = &[
    "auto",
    "llm",
    "team",
    "review",
    "document",
    "engineering",
    "lsfs",
    "litecua",
];

pub struct ChatStore {
    root: PathBuf,
    locks: [Mutex<()>; 32],
    creation: Mutex<()>,
    summaries: Mutex<HashMap<String, (SystemTime, u64, Value)>>,
}

impl ChatStore {
    pub fn open(root: &Path) -> io::Result<Self> {
        reject_link(root)?;
        fs::create_dir_all(root)?;
        let store = Self {
            root: root.to_owned(),
            locks: std::array::from_fn(|_| Mutex::new(())),
            creation: Mutex::new(()),
            summaries: Mutex::new(HashMap::new()),
        };
        for key in store.keys()? {
            let Ok(mut chat) = store.read(&key) else {
                continue;
            };
            let mut changed = false;
            for turn in chat["turns"].as_array_mut().unwrap() {
                if matches!(turn["status"].as_str(), Some("running" | "cancelling")) {
                    turn["status"] = json!("interrupted");
                    turn["answer"] =
                        json!("服务曾中断，请在控制台核对原运行。此请求不会自动重试。");
                    changed = true;
                }
            }
            if changed {
                store.save(&chat)?;
            }
        }
        Ok(store)
    }

    fn keys(&self) -> io::Result<Vec<String>> {
        Ok(fs::read_dir(&self.root)?
            .filter_map(Result::ok)
            .filter_map(|entry| {
                let path = entry.path();
                if path.extension()? != "json" || !entry.file_type().ok()?.is_file() {
                    return None;
                }
                Some(path.file_stem()?.to_str()?.to_owned())
            })
            .collect())
    }

    fn path(&self, key: &str) -> io::Result<PathBuf> {
        if !identity(key, 4) {
            return Err(invalid(
                "会话和请求 ID 格式无效（需为 4~64 位字母数字或下划线）",
            ));
        }
        Ok(self.root.join(format!("{key}.json")))
    }

    fn lock(&self, key: &str) -> std::sync::MutexGuard<'_, ()> {
        let mut hash = DefaultHasher::new();
        key.hash(&mut hash);
        self.locks[hash.finish() as usize % self.locks.len()]
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn read(&self, key: &str) -> io::Result<Value> {
        let chat = read_json(&self.path(key)?, LIMIT)?;
        if chat["id"] != key
            || !chat["title"].is_string()
            || !chat["updated"].is_number()
            || !chat["turns"].as_array().is_some_and(|v| v.len() <= 100)
        {
            return Err(invalid("会话记录无效"));
        }
        Ok(chat)
    }

    pub fn save(&self, chat: &Value) -> io::Result<()> {
        let key = chat["id"].as_str().ok_or_else(|| invalid("会话记录无效"))?;
        let _lock = self.lock(key);
        self.persist(key, chat)
    }

    fn persist(&self, key: &str, chat: &Value) -> io::Result<()> {
        write_json(&self.path(key)?, chat, LIMIT)?;
        self.summaries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key);
        Ok(())
    }

    pub fn listing(&self) -> io::Result<Vec<Value>> {
        let mut rows = Vec::new();
        for key in self.keys()? {
            let path = self.path(&key);
            let Ok(stat) = path.and_then(fs::symlink_metadata) else {
                continue;
            };
            let Ok(modified) = stat.modified() else {
                continue;
            };
            if !stat.is_file() {
                continue;
            }
            if let Some((time, size, row)) = self
                .summaries
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
            {
                if *time == modified && *size == stat.len() {
                    rows.push(row.clone());
                    continue;
                }
            }
            if let Ok(chat) = self.read(&key) {
                let row = json!({"id": key, "title": chat["title"], "updated": chat["updated"],
                    "turns": chat["turns"].as_array().unwrap().len()});
                self.summaries
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(key, (modified, stat.len(), row.clone()));
                rows.push(row);
            }
        }
        rows.sort_by(|a, b| {
            b["updated"]
                .as_f64()
                .unwrap()
                .total_cmp(&a["updated"].as_f64().unwrap())
        });
        Ok(rows)
    }

    pub fn intent(
        &self,
        key: &str,
        request: &str,
        signature: &Value,
        job_id: &Value,
    ) -> io::Result<(Value, Value, bool)> {
        self.path(key)?;
        self.path(request)?;
        let fields = signature
            .as_object()
            .ok_or_else(|| invalid("会话记录无效"))?;
        let mode = signature["mode"].as_str().unwrap_or("");
        if !MODES.contains(&mode) {
            return Err(invalid(format!("不支持的会话模式: {mode}")));
        }
        let _lock = self.lock(key);
        let _creation;
        let mut chat = match self.read(key) {
            Ok(chat) => chat,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                _creation = self.creation.lock().unwrap_or_else(|e| e.into_inner());
                if self.keys()?.len() >= 100 {
                    return Err(invalid("已达到 100 个会话上限，请管理员归档记录"));
                }
                let prompt = signature["prompt"]
                    .as_str()
                    .ok_or_else(|| invalid("Invalid prompt"))?;
                let title = if prompt.is_empty() {
                    "AIOS 协同任务".to_owned()
                } else {
                    prompt.chars().take(32).collect()
                };
                json!({"id":key,"title":title,"updated":now(),"turns":[]})
            }
            Err(e) => return Err(e),
        };
        let turns = chat["turns"].as_array_mut().unwrap();
        if let Some(turn) = turns.iter().find(|t| t["request_id"] == request) {
            if !fields.iter().all(|(k, v)| turn.get(k) == Some(v)) {
                return Err(invalid("同一请求 ID 不允许更改内容"));
            }
            let turn = turn.clone();
            return Ok((chat, turn, true));
        }
        if turns.len() >= 100 {
            return Err(invalid("当前会话已达 100 轮，请归档后新建对话"));
        }
        let mut turn = signature.clone();
        let record = turn.as_object_mut().unwrap();
        record.extend(
            json!({"request_id":request,"job_id":job_id,"syscall_id":null,"created":now(),
            "status":"running","answer":"","citations":[]})
            .as_object()
            .unwrap()
            .clone(),
        );
        turns.push(turn.clone());
        chat["updated"] = json!(now());
        self.persist(key, &chat)?;
        Ok((chat, turn, false))
    }

    pub fn update(&self, key: &str, request: &str, changes: &Value) -> io::Result<Value> {
        self.path(request)?;
        let _lock = self.lock(key);
        let mut chat = self.read(key)?;
        let turn = chat["turns"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|t| t["request_id"] == request)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "Request not found"))?;
        let updates = changes
            .as_object()
            .ok_or_else(|| invalid("Invalid turn changes"))?;
        turn.as_object_mut()
            .ok_or_else(|| invalid("会话记录无效"))?
            .extend(updates.clone());
        let result = turn.clone();
        chat["updated"] = json!(now());
        self.persist(key, &chat)?;
        Ok(result)
    }
}
