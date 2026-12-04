use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, BufWriter, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

const VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Lease {
    pub segment: usize,
    pub generation: u64,
    pub container: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Receipt {
    pub segment: usize,
    pub generation: u64,
    pub result: Value,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Publication {
    pub id: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct WorkflowState {
    pub workflow: String,
    pub manifest_sha256: String,
    pub command_sha256s: Vec<String>,
    pub generation: u64,
    pub active: Option<Lease>,
    pub receipts: Vec<Receipt>,
    pub publication: Option<Publication>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Snapshot {
    version: u32,
    workflows: BTreeMap<String, WorkflowState>,
}

pub struct SegmentStore {
    path: PathBuf,
    pending: PathBuf,
    snapshot: Snapshot,
    poisoned: bool,
    _lock: File,
}

fn invalid(detail: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, detail.into())
}

fn conflict(detail: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock, detail)
}

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn valid_result(value: &Value) -> bool {
    value.get("code").and_then(Value::as_i64) == Some(0)
        && value.get("output").and_then(Value::as_str).is_some()
}

fn append_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut extended = OsString::from(path.as_os_str());
    extended.push(suffix);
    PathBuf::from(extended)
}

fn directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

impl WorkflowState {
    fn publication_id(&self) -> String {
        format!("{}:{}", self.workflow, self.manifest_sha256)
    }

    fn check(&self) -> io::Result<()> {
        let valid_manifest = valid_id(&self.workflow)
            && valid_digest(&self.manifest_sha256)
            && !self.command_sha256s.is_empty()
            && self
                .command_sha256s
                .iter()
                .all(|digest| valid_digest(digest));
        let mut previous = 0;
        let valid_receipts = self.receipts.len() <= self.command_sha256s.len()
            && self.receipts.iter().enumerate().all(|(index, receipt)| {
                let valid = receipt.segment == index
                    && receipt.generation > previous
                    && receipt.generation <= self.generation
                    && valid_result(&receipt.result);
                previous = receipt.generation;
                valid
            });
        let valid_active = self.active.as_ref().is_none_or(|lease| {
            lease.segment == self.receipts.len()
                && lease.segment < self.command_sha256s.len()
                && lease.generation == self.generation
                && lease.generation > previous
                && valid_id(&lease.container)
        });
        let valid_publication = self.publication.as_ref().is_none_or(|publication| {
            self.active.is_none()
                && self.receipts.len() == self.command_sha256s.len()
                && publication.id == self.publication_id()
        });
        if valid_manifest && valid_receipts && valid_active && valid_publication {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "inconsistent workflow snapshot",
            ))
        }
    }
}

impl SegmentStore {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_owned();
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(append_suffix(&path, ".lock"))?;
        match lock.try_lock() {
            Ok(()) => (),
            Err(TryLockError::WouldBlock) => {
                return Err(conflict("another broker holds the workflow store"))
            }
            Err(TryLockError::Error(error)) => return Err(error),
        }
        let snapshot = match File::open(&path) {
            Ok(file) => serde_json::from_reader::<_, Snapshot>(io::BufReader::new(file))?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Snapshot {
                version: VERSION,
                workflows: BTreeMap::new(),
            },
            Err(error) => return Err(error),
        };
        if snapshot.version != VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported workflow store version",
            ));
        }
        for (workflow, state) in &snapshot.workflows {
            if workflow != &state.workflow {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "workflow key mismatch",
                ));
            }
            state.check()?;
        }
        let pending = append_suffix(&path, ".pending");
        if let Err(error) = fs::remove_file(&pending) {
            if error.kind() != io::ErrorKind::NotFound {
                return Err(error);
            }
        }
        Ok(Self {
            path,
            pending,
            snapshot,
            poisoned: false,
            _lock: lock,
        })
    }

    pub fn register(
        &mut self,
        workflow: &str,
        manifest_sha256: &str,
        command_sha256s: &[String],
    ) -> io::Result<WorkflowState> {
        self.ensure_available()?;
        if let Some(existing) = self.snapshot.workflows.get(workflow) {
            if existing.manifest_sha256 != manifest_sha256
                || existing.command_sha256s != command_sha256s
            {
                return Err(invalid(
                    "workflow already registered with a different manifest",
                ));
            }
            return Ok(existing.clone());
        }
        let state = WorkflowState {
            workflow: workflow.to_owned(),
            manifest_sha256: manifest_sha256.to_owned(),
            command_sha256s: command_sha256s.to_owned(),
            generation: 0,
            active: None,
            receipts: Vec::new(),
            publication: None,
        };
        self.save(state.clone())?;
        Ok(state)
    }

    pub fn status(&self, workflow: &str) -> io::Result<WorkflowState> {
        self.ensure_available()?;
        self.snapshot
            .workflows
            .get(workflow)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "workflow not registered"))
    }

    pub(crate) fn active_container_owned(&self, container: &str) -> bool {
        self.snapshot.workflows.values().any(|state| {
            state
                .active
                .as_ref()
                .is_some_and(|lease| lease.container == container)
        })
    }

    pub(crate) fn active_workflows(&self) -> Vec<String> {
        self.snapshot
            .workflows
            .values()
            .filter(|state| state.active.is_some())
            .map(|state| state.workflow.clone())
            .collect()
    }

    pub fn claim(
        &mut self,
        workflow: &str,
        segment: usize,
        container: &str,
        command_sha256: &str,
    ) -> io::Result<Lease> {
        let mut state = self.status(workflow)?;
        if state.active.is_some() {
            return Err(conflict("workflow already holds an active lease"));
        }
        if self.active_container_owned(container) {
            return Err(conflict("another workflow holds this container"));
        }
        if state.receipts.len() != segment
            || state.command_sha256s.get(segment).map(String::as_str) != Some(command_sha256)
            || !valid_id(container)
        {
            return Err(invalid("segment does not match the next uncommitted input"));
        }
        let generation = state
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("lease generation exhausted"))?;
        let lease = Lease {
            segment,
            generation,
            container: container.to_owned(),
        };
        state.generation = generation;
        state.active = Some(lease.clone());
        self.save(state)?;
        Ok(lease)
    }

    pub fn reclaim(
        &mut self,
        workflow: &str,
        generation: u64,
        container: &str,
    ) -> io::Result<WorkflowState> {
        let mut state = self.status(workflow)?;
        if !state
            .active
            .as_ref()
            .is_some_and(|lease| lease.generation == generation && lease.container == container)
        {
            return Err(conflict("stale or mismatched lease reclamation"));
        }
        state.active = None;
        self.save(state.clone())?;
        Ok(state)
    }

    pub fn commit(
        &mut self,
        workflow: &str,
        generation: u64,
        result: Value,
    ) -> io::Result<Receipt> {
        let mut state = self.status(workflow)?;
        let lease = state
            .active
            .take()
            .filter(|lease| lease.generation == generation)
            .ok_or_else(|| conflict("stale or missing lease at commit"))?;
        if !valid_result(&result) {
            return Err(invalid("receipt must contain successful tool output"));
        }
        let receipt = Receipt {
            segment: lease.segment,
            generation,
            result,
        };
        state.receipts.push(receipt.clone());
        self.save(state)?;
        Ok(receipt)
    }

    pub fn publish(&mut self, workflow: &str, manifest_sha256: &str) -> io::Result<WorkflowState> {
        let mut state = self.status(workflow)?;
        if state.manifest_sha256 != manifest_sha256 {
            return Err(invalid("publication manifest does not match workflow"));
        }
        if state.active.is_some() || state.receipts.len() != state.command_sha256s.len() {
            return Err(conflict("cannot publish an incomplete workflow"));
        }
        if state.publication.is_none() {
            state.publication = Some(Publication {
                id: state.publication_id(),
            });
            self.save(state.clone())?;
        }
        Ok(state)
    }

    fn ensure_available(&self) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other(
                "workflow persistence failed; restart broker to recover snapshot",
            ));
        }
        Ok(())
    }

    fn save(&mut self, state: WorkflowState) -> io::Result<()> {
        state.check()?;
        let mut next = self.snapshot.clone();
        next.workflows.insert(state.workflow.clone(), state);
        if let Err(error) = self.write_snapshot(&next) {
            self.poisoned = true;
            return Err(error);
        }
        self.snapshot = next;
        Ok(())
    }

    fn write_snapshot(&self, next: &Snapshot) -> io::Result<()> {
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&self.pending)?;
        let mut writer = BufWriter::new(file);
        serde_json::to_writer(&mut writer, next)?;
        writer.flush()?;
        writer.get_ref().sync_all()?;
        fs::rename(&self.pending, &self.path)?;
        File::open(directory(&self.path))?.sync_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path =
                std::env::temp_dir().join(format!("dzh-segments-{}-{nonce}", std::process::id()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[test]
    fn restart_reclaims_old_lease_and_preserves_contiguous_receipts() {
        let dir = TestDirectory::new();
        let path = dir.0.join("state.json");
        let manifest = "a".repeat(64);
        let commands = vec!["b".repeat(64), "c".repeat(64)];
        let mut first = SegmentStore::open(&path).unwrap();
        first.register("run", &manifest, &commands).unwrap();
        assert!(first.register("run", &commands[0], &commands).is_err());
        assert!(first.claim("run", 1, "container", &commands[1]).is_err());
        assert!(first.claim("run", 0, "container", &commands[1]).is_err());
        assert!(SegmentStore::open(&path).is_err());
        let started = first.claim("run", 0, "container", &commands[0]).unwrap();
        let zero = json!({"code": 0, "output": "ok\n"});
        let receipt = first
            .commit("run", started.generation, zero.clone())
            .unwrap();
        let interrupted = first.claim("run", 1, "old", &commands[1]).unwrap();
        assert!(first.publish("run", &manifest).is_err());
        drop(first);

        fs::write(append_suffix(&path, ".pending"), b"{incomplete JSON").unwrap();
        let mut second = SegmentStore::open(&path).unwrap();
        let snapshot = second.register("run", &manifest, &commands).unwrap();
        assert_eq!(snapshot.receipts, vec![receipt]);
        assert_eq!(snapshot.active, Some(interrupted.clone()));
        assert!(second.claim("run", 1, "new", &commands[1]).is_err());
        assert!(second
            .reclaim("run", interrupted.generation, "new")
            .is_err());
        second
            .reclaim("run", interrupted.generation, "old")
            .unwrap();
        let continued = second.claim("run", 1, "new", &commands[1]).unwrap();
        assert!(continued.generation > interrupted.generation);
        assert!(second
            .commit("run", interrupted.generation, zero.clone())
            .is_err());
        assert!(second
            .commit(
                "run",
                continued.generation,
                json!({"code": 1, "output": "failed"})
            )
            .is_err());
        second.commit("run", continued.generation, zero).unwrap();
        let report = second.publish("run", &manifest).unwrap();
        assert_eq!(report, second.publish("run", &manifest).unwrap());
        drop(second);

        let mut reopened = SegmentStore::open(&path).unwrap();
        assert_eq!(report, reopened.publish("run", &manifest).unwrap());
    }

    #[test]
    fn write_failure_stops_operations_until_restart() {
        let dir = TestDirectory::new();
        let path = dir.0.join("state.json");
        let commands = vec!["b".repeat(64)];
        let mut store = SegmentStore::open(&path).unwrap();
        store.register("run", &"a".repeat(64), &commands).unwrap();
        fs::create_dir(&store.pending).unwrap();
        assert!(store.claim("run", 0, "container", &commands[0]).is_err());
        assert!(store.status("run").is_err());
        drop(store);
        fs::remove_dir(append_suffix(&path, ".pending")).unwrap();
        assert_eq!(
            SegmentStore::open(&path)
                .unwrap()
                .status("run")
                .unwrap()
                .generation,
            0
        );
    }
}
