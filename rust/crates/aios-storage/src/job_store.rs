use crate::records::{identity, invalid, read_json, read_record_bytes, reject_link, write_json};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

const FIELDS: &[&str] = &[
    "id",
    "preset",
    "project",
    "status",
    "created",
    "finished",
    "workers",
    "policy",
    "model_budget",
    "context_mode",
    "states",
    "attempts",
    "context_refs",
    "results",
    "events",
    "engineering",
    "error",
];

#[derive(Clone, Copy, PartialEq)]
pub enum JobLayout {
    Console,
    Index,
}

#[derive(Default)]
struct ConsoleIndex {
    directory_mtime: Option<SystemTime>,
    last_scan: Option<Instant>,
    by_path: HashMap<PathBuf, SystemTime>,
    by_time: BTreeSet<(SystemTime, PathBuf)>,
}

impl ConsoleIndex {
    fn refresh(&mut self, root: &Path) -> io::Result<()> {
        let stamp = fs::metadata(root)?.modified()?;
        // Directory timestamps can coalesce updates, especially during rapid
        // maintenance. Periodic reconciliation bounds the age of those entries.
        if self.directory_mtime == Some(stamp)
            && self
                .last_scan
                .is_some_and(|t| t.elapsed() < Duration::from_secs(1))
        {
            return Ok(());
        }
        let mut rebuilt = Self::default();
        for entry in fs::read_dir(root)?.filter_map(Result::ok) {
            let path = entry.path();
            if path.extension().is_some_and(|s| s == "json") {
                if let Ok(time) = fs::symlink_metadata(&path).and_then(|m| m.modified()) {
                    rebuilt.record(path, time);
                }
            }
        }
        rebuilt.directory_mtime = Some(stamp);
        rebuilt.last_scan = Some(Instant::now());
        *self = rebuilt;
        Ok(())
    }

    fn record(&mut self, path: PathBuf, time: SystemTime) {
        if let Some(old) = self.by_path.insert(path.clone(), time) {
            self.by_time.remove(&(old, path.clone()));
        }
        self.by_time.insert((time, path));
    }
}

const SUMMARY_WINDOW: usize = 30;
const MAX_CACHED_RECORD: usize = 64 * 1024;

#[derive(Default)]
struct ConsoleSummaries {
    entries: HashMap<PathBuf, (Box<[u8]>, Value)>,
    hits: u64,
    misses: u64,
    hit_bytes: u64,
}

#[derive(Clone)]
pub struct JobStore {
    root: PathBuf,
    layout: JobLayout,
    console_index: Arc<Mutex<ConsoleIndex>>,
    summaries: Arc<Mutex<ConsoleSummaries>>,
}

impl JobStore {
    pub fn open(root: &Path, layout: JobLayout) -> io::Result<Self> {
        reject_link(root)?;
        fs::create_dir_all(root)?;
        Ok(Self {
            root: root.to_owned(),
            layout,
            console_index: Arc::default(),
            summaries: Arc::default(),
        })
    }

    fn path(&self, id: &str) -> io::Result<PathBuf> {
        if !identity(id, 6) {
            return Err(invalid("Invalid job identity"));
        }
        Ok(match self.layout {
            JobLayout::Console => self.root.join(format!("{id}.json")),
            JobLayout::Index => {
                let directory = self.root.join(id);
                reject_link(&directory)?;
                directory.join("job.json")
            }
        })
    }

    fn limit(&self) -> usize {
        match self.layout {
            JobLayout::Console => 1024 * 1024,
            JobLayout::Index => 512 * 1024,
        }
    }

    fn index_fields(value: &Value) -> Value {
        Value::Object(
            FIELDS
                .iter()
                .filter_map(|&k| Some((k.to_owned(), value.get(k)?.clone())))
                .collect(),
        )
    }

    pub fn save(&self, job: &Value) -> io::Result<()> {
        let path = self.path(job["id"].as_str().unwrap_or(""))?;
        if self.layout == JobLayout::Console {
            write_json(&path, job, self.limit())?;
            let mut index = self.console_index.lock().unwrap_or_else(|e| e.into_inner());
            if !crate::optimization_enabled("B2") {
                index.refresh(&self.root)?;
            }
            // The first load (last_scan == None) still builds the full index. An
            // atomic rename invalidates the directory stamp on every write, so
            // refresh only on reads. Never advance last_scan here: maintenance
            // changes are reconciled within one second even under steady writes.
            // Sample after taking the mutex, in case this id was saved twice.
            let mtime = fs::symlink_metadata(&path).and_then(|m| m.modified()).ok();
            let dir_mtime = fs::metadata(&self.root).and_then(|m| m.modified()).ok();
            index.directory_mtime = None;
            if let Some(mtime) = mtime {
                index.record(path, mtime);
                index.directory_mtime = dir_mtime;
            }
            return Ok(());
        }
        fs::create_dir_all(path.parent().unwrap())?;
        let mut data = Self::index_fields(job);
        data["schema"] = json!(1);
        write_json(&path, &data, self.limit())
    }

    pub fn load(&self, limit: usize) -> io::Result<Vec<Value>> {
        if limit == 0 || !self.root.try_exists()? {
            return Ok(Vec::new());
        }
        if self.layout == JobLayout::Console {
            return self.load_console(limit);
        }
        let mut candidates = Vec::new();
        for entry in fs::read_dir(&self.root)?.filter_map(Result::ok) {
            let name = entry.file_name();
            let Some(id) = name.to_str() else { continue };
            let Ok(path) = self.path(id) else { continue };
            let Ok(mut data) = read_json(&path, self.limit()) else {
                continue;
            };
            if data["id"] != id || data["schema"] != 1 {
                continue;
            }
            let Some(created) = data["created"].as_f64() else {
                continue;
            };
            data = Self::index_fields(&data);
            if matches!(data["status"].as_str(), Some("running" | "cancelling")) {
                data["status"] = json!("interrupted");
                data["error"] = json!("服务曾中断，此记录不会自动续跑或重复调用模型");
            }
            candidates.push((created, data));
            if candidates.len() > limit {
                let (oldest, _) = candidates
                    .iter()
                    .enumerate()
                    .min_by(|(_, (left, _)), (_, (right, _))| left.total_cmp(right))
                    .unwrap();
                candidates.swap_remove(oldest);
            }
        }
        candidates.sort_by(|a, b| b.0.total_cmp(&a.0));
        Ok(candidates.into_iter().map(|(_, value)| value).collect())
    }

    pub fn read_console_job(&self, id: &str) -> io::Result<Value> {
        if self.layout != JobLayout::Console {
            return Err(invalid("Expected a console job store"));
        }
        Self::console_data(id, read_json(&self.path(id)?, self.limit())?)
    }

    fn console_data(id: &str, mut data: Value) -> io::Result<Value> {
        if data["id"] != id || data.get("status").is_none() {
            return Err(invalid("Invalid console job record"));
        }
        if matches!(data["status"].as_str(), Some("running" | "cancelling")) {
            data["status"] = json!("interrupted");
        }
        Ok(data)
    }

    fn console_window(&self, limit: usize) -> io::Result<Vec<PathBuf>> {
        // The Python console chooses the newest filenames first. An unreadable
        // record occupies its place in that window and must not revive an older job.
        let mut index = self.console_index.lock().unwrap_or_else(|e| e.into_inner());
        index.refresh(&self.root)?;
        Ok(index
            .by_time
            .iter()
            .rev()
            .take(limit)
            .map(|(_, path)| path.clone())
            .collect())
    }

    fn load_console(&self, limit: usize) -> io::Result<Vec<Value>> {
        let mut jobs = Vec::new();
        for path in self.console_window(limit)?.into_iter().rev() {
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if let Ok(data) =
                read_json(&path, self.limit()).and_then(|value| Self::console_data(stem, value))
            {
                jobs.push(data);
            }
        }
        Ok(jobs)
    }

    /// Reuse only the status projection of a byte-identical, freshly read record.
    /// This lock serializes snapshot readers only. Saves never acquire it.
    pub fn load_console_summaries(&self) -> io::Result<Vec<Value>> {
        if self.layout != JobLayout::Console {
            return Err(invalid("Expected a console job store"));
        }
        let mut cache = self.summaries.lock().unwrap_or_else(|e| e.into_inner());
        if !self.root.try_exists()? {
            cache.entries.clear();
            return Ok(Vec::new());
        }
        let paths = self.console_window(SUMMARY_WINDOW)?;
        let mut previous = std::mem::take(&mut cache.entries);
        let mut jobs = Vec::with_capacity(paths.len());
        for path in paths.into_iter().rev() {
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            let Ok(bytes) = read_record_bytes(&path, self.limit()) else {
                continue;
            };
            if let Some((raw, summary)) = previous.remove(&path) {
                if raw.as_ref() == bytes.as_slice() {
                    cache.hits = cache.hits.saturating_add(1);
                    cache.hit_bytes = cache.hit_bytes.saturating_add(raw.len() as u64);
                    jobs.push(summary.clone());
                    cache.entries.insert(path, (raw, summary));
                    continue;
                }
            }
            cache.misses = cache.misses.saturating_add(1);
            let Ok(value) = serde_json::from_slice(&bytes) else {
                continue;
            };
            let Ok(data) = Self::console_data(stem, value) else {
                continue;
            };
            let summary = json!({
                "id": data["id"], "preset": data["preset"], "project": data["project"],
                "policy": data["policy"], "status": data["status"], "finished": data["finished"],
            });
            if bytes.len() <= MAX_CACHED_RECORD {
                cache
                    .entries
                    .insert(path, (bytes.into_boxed_slice(), summary.clone()));
            }
            jobs.push(summary);
        }
        Ok(jobs)
    }

    /// Hits and misses count bounded record reads, including JSON parse failures.
    pub fn console_summary_stats(&self) -> Value {
        let cache = self.summaries.lock().unwrap_or_else(|e| e.into_inner());
        json!({
            "hits": cache.hits,
            "misses": cache.misses,
            "hit_bytes": cache.hit_bytes,
            "entries": cache.entries.len() as u64,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn summaries_share_hits_but_revalidate_equal_length_edits_and_errors() {
        let dir = tempfile::tempdir().unwrap();
        let store = JobStore::open(dir.path(), JobLayout::Console).unwrap();
        let reader = store.clone();
        let path = dir.path().join("native01.json");
        let mut job = json!({"id":"native01","status":"running","project":"order_service",
            "events":[1,2,3],"preset":"engineering","policy":"fair","finished":null});
        store.save(&job).unwrap();
        let size = fs::metadata(&path).unwrap().len();
        let first = reader.load_console_summaries().unwrap();
        assert_eq!(
            first,
            [json!({"id":"native01","status":"interrupted",
            "project":"order_service","preset":"engineering","policy":"fair","finished":null})]
        );
        assert_eq!(store.load_console_summaries().unwrap(), first);
        assert_eq!(
            store.console_summary_stats(),
            json!({"hits":1,"misses":1,"hit_bytes":size,"entries":1})
        );
        job["policy"] = json!("fifo");
        fs::write(&path, job.to_string()).unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), size);
        assert_eq!(
            reader.load_console_summaries().unwrap()[0]["policy"],
            "fifo"
        );
        assert_eq!(store.load(30).unwrap()[0]["events"], job["events"]);
        assert_eq!(store.console_summary_stats()["misses"], 2);
        job["status"] = json!("cancelling");
        store.save(&job).unwrap();
        assert_eq!(
            reader.load_console_summaries().unwrap()[0]["status"],
            "interrupted"
        );
        fs::write(&path, b"{").unwrap();
        assert!(reader.load_console_summaries().unwrap().is_empty());
        assert_eq!(store.console_summary_stats()["entries"], 0);
        store.save(&job).unwrap();
        assert_eq!(reader.load_console_summaries().unwrap().len(), 1);
        fs::remove_file(&path).unwrap();
        assert!(reader.load_console_summaries().unwrap().is_empty());
        assert_eq!(store.console_summary_stats()["entries"], 0);
    }

    #[test]
    fn summaries_respect_record_and_cache_limits() {
        let dir = tempfile::tempdir().unwrap();
        let store = JobStore::open(dir.path(), JobLayout::Console).unwrap();
        let path = dir.path().join("native01.json");
        let mut bytes = json!({"id":"native01","status":"succeeded","finished":42})
            .to_string()
            .into_bytes();
        bytes.resize(MAX_CACHED_RECORD, b' ');
        fs::write(&path, &bytes).unwrap();
        let expected = store.load_console_summaries().unwrap();
        assert_eq!(expected[0]["finished"], 42);
        assert_eq!(store.console_summary_stats()["entries"], 1);
        for size in [MAX_CACHED_RECORD + 1, store.limit()] {
            bytes.resize(size, b' ');
            fs::write(&path, &bytes).unwrap();
            assert_eq!(store.load_console_summaries().unwrap(), expected);
            assert_eq!(store.console_summary_stats()["entries"], 0);
        }
        bytes.push(b' ');
        fs::write(&path, &bytes).unwrap();
        assert!(store.load_console_summaries().unwrap().is_empty());
        assert!(store.load(30).unwrap().is_empty());
    }

    #[test]
    fn summaries_never_fill_a_bad_window_slot_from_older_files() {
        let dir = tempfile::tempdir().unwrap();
        let store = JobStore::open(dir.path(), JobLayout::Console).unwrap();
        for i in 0..=SUMMARY_WINDOW {
            let id = format!("native{i:02}");
            store.save(&json!({"id":id,"status":"queued"})).unwrap();
        }
        let full = store.load(SUMMARY_WINDOW).unwrap();
        let first = store.load_console_summaries().unwrap();
        assert_eq!(first.len(), SUMMARY_WINDOW);
        assert_eq!(store.console_summary_stats()["entries"], SUMMARY_WINDOW);
        for (summary, job) in first.iter().zip(&full) {
            assert_eq!(summary["id"], job["id"]);
        }
        let newest = full.last().unwrap()["id"].as_str().unwrap();
        fs::write(store.path(newest).unwrap(), b"{}").unwrap();
        assert_eq!(
            store.load_console_summaries().unwrap(),
            &first[..SUMMARY_WINDOW - 1]
        );
        assert_eq!(store.console_summary_stats()["entries"], SUMMARY_WINDOW - 1);
    }

    #[cfg(unix)]
    #[test]
    fn cached_summary_cannot_be_served_through_a_link() {
        let dir = tempfile::tempdir().unwrap();
        let store = JobStore::open(dir.path(), JobLayout::Console).unwrap();
        store
            .save(&json!({"id":"native01","status":"queued"}))
            .unwrap();
        assert_eq!(store.load_console_summaries().unwrap().len(), 1);
        let path = store.path("native01").unwrap();
        let target = dir.path().join("target");
        fs::rename(&path, &target).unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        assert!(store.load_console_summaries().unwrap().is_empty());
        assert_eq!(store.console_summary_stats()["entries"], 0);
    }

    #[test]
    fn saves_update_the_window_without_resetting_reconciliation() {
        let dir = tempfile::tempdir().unwrap();
        let store = JobStore::open(dir.path(), JobLayout::Console).unwrap();
        store
            .save(&json!({"id":"native00","status":"queued"}))
            .unwrap();
        let other = JobStore::open(dir.path(), JobLayout::Console).unwrap();
        other
            .save(&json!({"id":"native01","status":"queued"}))
            .unwrap();
        // Filesystems may coalesce two renames into the same directory mtime.
        // Make this external change observable independently of clock granularity.
        #[cfg(unix)]
        fs::File::open(dir.path())
            .unwrap()
            .set_modified(SystemTime::now() + Duration::from_secs(2))
            .unwrap();
        #[cfg(not(unix))]
        {
            store.console_index.lock().unwrap().last_scan = None;
        }
        assert_eq!(store.load(2).unwrap().len(), 2);
        let first = store.console_index.lock().unwrap().last_scan;
        for status in ["running", "succeeded"] {
            store
                .save(&json!({"id":"native00","status":status}))
                .unwrap();
        }
        if crate::optimization_enabled("B2") {
            assert_eq!(store.console_index.lock().unwrap().last_scan, first);
        }
        assert_eq!(
            store.load(2).unwrap(),
            JobStore::open(dir.path(), JobLayout::Console)
                .unwrap()
                .load(2)
                .unwrap()
        );
        fs::remove_file(dir.path().join("native01.json")).unwrap();
        store.console_index.lock().unwrap().last_scan = None;
        assert_eq!(store.load(2).unwrap().len(), 1);
    }

    #[test]
    fn shared_index_keeps_window_and_rebuilds_after_restart() {
        let temp = tempfile::tempdir().unwrap();
        let store = JobStore::open(temp.path(), JobLayout::Console).unwrap();
        let writer = store.clone();
        assert!(store.load(1).unwrap().is_empty());
        writer
            .save(&json!({"id":"first00","status":"running"}))
            .unwrap();
        assert_eq!(store.load(1).unwrap()[0]["status"], "interrupted");
        writer
            .save(&json!({"id":"second0","status":"succeeded"}))
            .unwrap();
        assert_eq!(store.load(2).unwrap().len(), 2);
        let newest = temp.path().join("unfinished.json");
        fs::write(&newest, b"{").unwrap();
        fs::File::options()
            .write(true)
            .open(&newest)
            .unwrap()
            .set_modified(SystemTime::now() + std::time::Duration::from_secs(10))
            .unwrap();
        store.console_index.lock().unwrap().last_scan = None;
        assert!(store.load(1).unwrap().is_empty());
        let restored = JobStore::open(temp.path(), JobLayout::Console).unwrap();
        assert_eq!(restored.load(3).unwrap(), store.load(3).unwrap());
        fs::remove_file(newest).unwrap();
        restored.console_index.lock().unwrap().last_scan = None;
        assert_eq!(restored.load(1).unwrap().len(), 1);
    }
}
