use crate::Result;
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{Read, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;

const MAX_OBJECT: usize = 16 * 1024 * 1024;
const MAX_STORED: usize = 128 * 1024 * 1024;
const MAX_INBOX: usize = 128;
const MAX_PENDING: usize = 4096;
const MAX_RECEIPTS: usize = 4096;

pub(crate) fn workflow_holder(id: &str) -> String {
    serde_json::json!(["workflow", id]).to_string()
}

pub(crate) fn workflow_identities(id: &str) -> BTreeSet<String> {
    BTreeSet::from([workflow_holder(id), format!("workflow:{id}")])
}

struct Context {
    data: Vec<u8>,
    gzip: bool,
    readers: BTreeSet<String>,
    holders: BTreeSet<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct ContextStats {
    pub unique_objects: usize,
    pub physical_bytes_stored: usize,
    pub logical_bytes_written: usize,
    pub dedup_hits: usize,
}

#[derive(Default)]
pub struct ContextStore {
    objects: BTreeMap<String, Context>,
    stats: ContextStats,
    db: Option<Connection>,
    _lock: Option<std::fs::File>,
    cache: RefCell<VecDeque<(String, usize, Value)>>,
}

impl ContextStore {
    pub fn open(directory: impl AsRef<Path>) -> Result<Self> {
        Self::open_store(directory.as_ref(), None)
    }

    pub fn open_runtime(directory: &Path) -> Result<Self> {
        let previous = directory.join("ipc/contexts.sqlite3");
        Self::open_store(directory, Some(&previous))
    }

    fn open_store(directory: &Path, previous: Option<&Path>) -> Result<Self> {
        std::fs::create_dir_all(directory)?;
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join("contexts.lock"))?;
        lock.try_lock()?;
        let db = Connection::open(directory.join("contexts.sqlite3"))?;
        db.execute_batch("PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS contexts(id TEXT PRIMARY KEY, data BLOB NOT NULL, gzip INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS readers(id TEXT NOT NULL, reader TEXT NOT NULL, PRIMARY KEY(id, reader));
            CREATE TABLE IF NOT EXISTS context_holders(id TEXT NOT NULL, holder TEXT NOT NULL, PRIMARY KEY(id, holder));")?;
        let version: u32 = db.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if version == 0 {
            db.execute_batch(
                "BEGIN IMMEDIATE;
                INSERT OR IGNORE INTO context_holders SELECT id,reader FROM readers;
                PRAGMA user_version=1;
                COMMIT;",
            )?;
        }
        if let Some(previous) = previous.filter(|path| path.is_file()) {
            Self::merge_previous_ipc(&db, previous)?;
        }
        let mut objects = BTreeMap::new();
        let mut stats = ContextStats::default();
        {
            let mut statement = db.prepare("SELECT id, data, gzip FROM contexts")?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            })?;
            for row in rows {
                let (id, data, gzip) = row?;
                stats.physical_bytes_stored += data.len();
                objects.insert(
                    id,
                    Context {
                        data,
                        gzip,
                        readers: BTreeSet::new(),
                        holders: BTreeSet::new(),
                    },
                );
            }
            let mut statement = db.prepare("SELECT id, reader FROM readers")?;
            let rows = statement.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (id, reader) = row?;
                objects
                    .get_mut(&id)
                    .ok_or("orphan context reader")?
                    .readers
                    .insert(reader);
            }
            let mut statement = db.prepare("SELECT id,holder FROM context_holders")?;
            for row in statement.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })? {
                let (id, holder) = row?;
                objects
                    .get_mut(&id)
                    .ok_or("orphan context holder")?
                    .holders
                    .insert(holder);
            }
        }
        stats.unique_objects = objects.len();
        Ok(Self {
            objects,
            stats,
            db: Some(db),
            _lock: Some(lock),
            cache: RefCell::default(),
        })
    }

    fn merge_previous_ipc(db: &Connection, previous: &Path) -> Result<()> {
        db.execute_batch("CREATE TABLE IF NOT EXISTS context_migrations(name TEXT PRIMARY KEY);")?;
        let imported: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM context_migrations WHERE name='ipc')",
            [],
            |row| row.get(0),
        )?;
        if imported {
            return Ok(());
        }
        let mut source = reqwest::Url::from_file_path(previous.canonicalize()?)
            .map_err(|_| "invalid previous IPC database path")?;
        source.query_pairs_mut().append_pair("mode", "ro");
        db.execute("ATTACH DATABASE ? AS previous_ipc", [source.as_str()])?;
        let version: u32 =
            db.query_row("PRAGMA previous_ipc.user_version", [], |row| row.get(0))?;
        db.execute_batch(
            "BEGIN IMMEDIATE;
             INSERT OR IGNORE INTO contexts SELECT * FROM previous_ipc.contexts;
             INSERT OR IGNORE INTO readers SELECT * FROM previous_ipc.readers;",
        )?;
        db.execute(
            if version == 0 {
                "INSERT OR IGNORE INTO context_holders SELECT id, reader FROM previous_ipc.readers"
            } else {
                "INSERT OR IGNORE INTO context_holders SELECT * FROM previous_ipc.context_holders"
            },
            [],
        )?;
        db.execute_batch(
            "INSERT INTO context_migrations VALUES ('ipc'); COMMIT; DETACH DATABASE previous_ipc;",
        )?;
        Ok(())
    }

    pub fn put(&mut self, owner: &str, value: &Value) -> Result<String> {
        self.put_held(owner, owner, value)
    }

    pub fn put_shared(
        &mut self,
        owner: &str,
        value: &Value,
        readers: &BTreeSet<String>,
    ) -> Result<String> {
        self.put_authorized(owner, owner, value, readers)
    }

    pub fn put_held(&mut self, owner: &str, holder: &str, value: &Value) -> Result<String> {
        self.put_authorized(owner, holder, value, &BTreeSet::new())
    }

    pub fn put_authorized(
        &mut self,
        owner: &str,
        holder: &str,
        value: &Value,
        authorized: &BTreeSet<String>,
    ) -> Result<String> {
        let raw = serde_json::to_vec(value)?;
        if raw.len() > MAX_OBJECT {
            return Err("context object exceeds 16 MiB".into());
        }
        let id = format!("ctx_{:x}", Sha256::digest(&raw));
        let size = raw.len();
        if let Some(existing) = self.objects.get_mut(&id) {
            if let Some(db) = &mut self.db {
                let tx = db.transaction()?;
                tx.execute(
                    "INSERT OR IGNORE INTO readers VALUES (?, ?)",
                    params![id, owner],
                )?;
                for reader in authorized {
                    tx.execute(
                        "INSERT OR IGNORE INTO readers VALUES (?, ?)",
                        params![id, reader],
                    )?;
                }
                tx.execute(
                    "INSERT OR IGNORE INTO context_holders VALUES (?, ?)",
                    params![id, holder],
                )?;
                tx.commit()?;
            }
            existing.readers.insert(owner.to_owned());
            existing.readers.extend(authorized.iter().cloned());
            existing.holders.insert(holder.to_owned());
            self.stats.dedup_hits = self.stats.dedup_hits.saturating_add(1);
        } else {
            let mut record = Context {
                data: raw,
                gzip: false,
                readers: authorized
                    .iter()
                    .cloned()
                    .chain([owner.to_owned()])
                    .collect(),
                holders: BTreeSet::from([holder.to_owned()]),
            };
            if record.data.len() >= 256 {
                let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
                encoder.write_all(&record.data)?;
                let compressed = encoder.finish()?;
                if compressed.len() < record.data.len() {
                    record.data = compressed;
                    record.gzip = true;
                }
            }
            if self
                .stats
                .physical_bytes_stored
                .saturating_add(record.data.len())
                > MAX_STORED
            {
                return Err("context store exceeds 128 MiB".into());
            }
            if let Some(db) = &mut self.db {
                let transaction = db.transaction()?;
                transaction.execute(
                    "INSERT INTO contexts VALUES (?, ?, ?)",
                    params![id, record.data, record.gzip],
                )?;
                for reader in &record.readers {
                    transaction
                        .execute("INSERT INTO readers VALUES (?, ?)", params![id, reader])?;
                }
                transaction.execute(
                    "INSERT INTO context_holders VALUES (?, ?)",
                    params![id, holder],
                )?;
                transaction.commit()?;
            }
            self.stats.physical_bytes_stored += record.data.len();
            self.objects.insert(id.clone(), record);
            self.stats.unique_objects += 1;
        }
        self.stats.logical_bytes_written = self.stats.logical_bytes_written.saturating_add(size);
        Ok(id)
    }

    fn authorized(&self, id: &str, reader: &str) -> Result<&Context> {
        self.objects
            .get(id)
            .filter(|ctx| ctx.readers.contains(reader))
            .ok_or_else(|| "context access denied".into())
    }

    pub fn can_read(&self, id: &str, reader: &str) -> bool {
        self.authorized(id, reader).is_ok()
    }

    pub fn grant_refs(&mut self, ids: &[String], sender: &str, recipient: &str) -> Result<()> {
        self.grant_access(ids, sender, recipient, true)
    }

    pub fn grant_access(
        &mut self,
        ids: &[String],
        sender: &str,
        recipient: &str,
        retain: bool,
    ) -> Result<()> {
        for id in ids {
            self.authorized(id, sender)?;
        }
        if let Some(db) = &mut self.db {
            let transaction = db.transaction()?;
            for id in ids {
                transaction.execute(
                    "INSERT OR IGNORE INTO readers VALUES (?, ?)",
                    params![id, recipient],
                )?;
                if retain {
                    transaction.execute(
                        "INSERT OR IGNORE INTO context_holders VALUES (?, ?)",
                        params![id, recipient],
                    )?;
                }
            }
            transaction.commit()?;
        }
        for id in ids {
            let ctx = self.objects.get_mut(id).expect("checked context");
            ctx.readers.insert(recipient.to_owned());
            if retain {
                ctx.holders.insert(recipient.to_owned());
            }
        }
        Ok(())
    }

    pub fn release_agent(&mut self, agent: &str) -> Result<usize> {
        self.release_identities(&BTreeSet::from([agent.to_owned()]))
    }

    pub fn release_workflow(&mut self, id: &str) -> Result<usize> {
        self.release_identities(&workflow_identities(id))
    }

    pub(crate) fn release_identities(&mut self, identities: &BTreeSet<String>) -> Result<usize> {
        self.release_identities_with(identities, |_| Ok(()))
    }

    pub(crate) fn purge_checkpoint(
        &mut self,
        checkpoint_db: &Path,
        id: &str,
        identities: &BTreeSet<String>,
    ) -> Result<()> {
        let db = self
            .db
            .as_ref()
            .ok_or("checkpoint purge requires persistent contexts")?;
        db.pragma_update(None, "foreign_keys", true)?;
        db.execute(
            "ATTACH DATABASE CAST(? AS TEXT) AS checkpoint",
            [checkpoint_db.as_os_str().as_encoded_bytes()],
        )?;
        self.release_identities_with(identities, |tx| {
            tx.execute("DELETE FROM checkpoint.workflows WHERE id=?", [id])?;
            Ok(())
        })?;
        Ok(())
    }

    fn release_identities_with(
        &mut self,
        identities: &BTreeSet<String>,
        finish: impl FnOnce(&rusqlite::Transaction<'_>) -> rusqlite::Result<()>,
    ) -> Result<usize> {
        let reclaims: Vec<_> = self
            .objects
            .iter()
            .filter(|(_, ctx)| !ctx.holders.is_empty() && ctx.holders.is_subset(identities))
            .map(|(id, _)| id.clone())
            .collect();
        if let Some(db) = &mut self.db {
            let tx = db.transaction()?;
            for identity in identities {
                tx.execute("DELETE FROM context_holders WHERE holder=?", [identity])?;
                tx.execute("DELETE FROM readers WHERE reader=?", [identity])?;
            }
            for id in &reclaims {
                tx.execute("DELETE FROM readers WHERE id=?", [id])?;
                tx.execute("DELETE FROM contexts WHERE id=?", [id])?;
            }
            finish(&tx)?;
            tx.commit()?;
        }
        for id in &reclaims {
            if let Some(ctx) = self.objects.remove(id) {
                self.stats.physical_bytes_stored -= ctx.data.len();
            }
        }
        self.cache
            .borrow_mut()
            .retain(|(id, _, _)| self.objects.contains_key(id));
        for ctx in self.objects.values_mut() {
            ctx.holders.retain(|holder| !identities.contains(holder));
            ctx.readers.retain(|reader| !identities.contains(reader));
        }
        self.stats.unique_objects = self.objects.len();
        Ok(reclaims.len())
    }

    pub fn get(&self, id: &str, reader: &str) -> Result<Value> {
        let ctx = self.authorized(id, reader)?;
        let mut cache = self.cache.borrow_mut();
        if let Some(index) = cache.iter().position(|(key, _, _)| key == id) {
            let entry = cache.remove(index).expect("cached index exists");
            let value = entry.2.clone();
            cache.push_back(entry);
            return Ok(value);
        }
        let decoded;
        let raw = if ctx.gzip {
            let mut output = Vec::new();
            GzDecoder::new(ctx.data.as_slice())
                .take((MAX_OBJECT + 1) as u64)
                .read_to_end(&mut output)?;
            if output.len() > MAX_OBJECT {
                return Err("decompressed context exceeds limit".into());
            }
            decoded = output;
            decoded.as_slice()
        } else {
            ctx.data.as_slice()
        };
        if format!("ctx_{:x}", Sha256::digest(raw)) != id {
            return Err("context integrity check failed".into());
        }
        let value: Value = serde_json::from_slice(raw)?;
        const CACHE_BYTES: usize = 8 * 1024 * 1024;
        if raw.len() <= CACHE_BYTES {
            let mut bytes = cache.iter().map(|(_, size, _)| size).sum::<usize>() + raw.len();
            while cache.len() >= 64 || bytes > CACHE_BYTES {
                if let Some((_, size, _)) = cache.pop_front() {
                    bytes -= size;
                }
            }
            cache.push_back((id.to_owned(), raw.len(), value.clone()));
        }
        Ok(value)
    }

    pub fn budget_view(&self, id: &str, reader: &str, budget: usize) -> Result<Value> {
        if budget < 2 {
            return Err("context byte budget must be at least two".into());
        }
        let content = self.get(id, reader)?;
        let raw = serde_json::to_vec(&content)?;
        if raw.len() <= budget {
            return Ok(
                json!({"ctx_id": id, "truncated": false, "raw_bytes": raw.len(),
                             "view_bytes": raw.len(), "content": content}),
            );
        }
        let mut view = Map::new();
        let candidates = std::iter::once(("_context_ref", json!(id))).chain(
            ["goal", "constraints", "claims", "summary", "status"]
                .into_iter()
                .filter_map(|key| content.get(key).map(|value| (key, value.clone()))),
        );
        for (key, value) in candidates {
            view.insert(key.to_owned(), value);
            if serde_json::to_vec(&view)?.len() > budget {
                view.remove(key);
            }
        }
        let view_bytes = serde_json::to_vec(&view)?.len();
        Ok(
            json!({"ctx_id": id, "truncated": true, "raw_bytes": raw.len(), "view_bytes": view_bytes, "content": view}),
        )
    }

    pub fn read_page(&self, id: &str, reader: &str, offset: usize, limit: usize) -> Result<Value> {
        if !(1..=65536).contains(&limit) {
            return Err("context page size must be 1–65536".into());
        }
        let data = serde_json::to_string(&self.get(id, reader)?)?;
        let total_chars = data.chars().count();
        let slice: String = data.chars().skip(offset).take(limit).collect();
        Ok(
            json!({"ctx_id": id, "offset": offset, "limit": limit, "total_chars": total_chars,
                  "has_more": offset.saturating_add(limit) < total_chars, "slice": slice}),
        )
    }

    pub fn stats(&self) -> ContextStats {
        self.stats.clone()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailRequest {
    pub request_id: String,
    pub recipient: String,
    pub payload: Value,
    #[serde(default)]
    pub context_refs: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Message {
    pub id: String,
    pub sender: String,
    pub created_at_ms: u64,
    pub delivery_count: u32,
    pub acked: bool,
    #[serde(flatten)]
    pub request: MailRequest,
}

#[derive(Default)]
pub struct Mailbox {
    tokens: BTreeMap<String, Option<[u8; 32]>>,
    messages: BTreeMap<(String, String), Message>,
    inboxes: BTreeMap<String, VecDeque<(String, String)>>,
    receipts: BTreeMap<(String, String), DeliveryReceipt>,
    receipt_order: VecDeque<(String, String)>,
}

struct DeliveryReceipt {
    id: String,
    recipient: String,
    created_at_ms: u64,
    delivery_count: u32,
    fingerprint: [u8; 32],
    discarded: bool,
}

fn token_digest(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

impl Mailbox {
    pub fn issue_token(&mut self, agent: &str) -> Result<String> {
        if agent.trim().is_empty() || agent.len() > 128 {
            return Err("invalid agent name".into());
        }
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes)?;
        let token = bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        self.tokens
            .insert(agent.to_owned(), Some(token_digest(&token)));
        Ok(token)
    }

    pub fn revoke_token(&mut self, agent: &str) {
        self.tokens.insert(agent.to_owned(), None);
    }

    pub fn terminate_recipient(&mut self, recipient: &str) -> usize {
        self.revoke_token(recipient);
        let inbox = self.inboxes.remove(recipient).unwrap_or_default();
        let discarded = inbox.len();
        for key in inbox {
            self.finish_delivery(key, true);
        }
        discarded
    }

    pub fn authenticate(&self, agent: &str, token: &str) -> Result<()> {
        if !self
            .tokens
            .get(agent)
            .and_then(Option::as_ref)
            .is_some_and(|digest| bool::from(digest.ct_eq(&token_digest(token))))
        {
            return Err("invalid or revoked mailbox credential".into());
        }
        Ok(())
    }

    pub fn authenticate_local(&self, agent: &str, token: Option<&str>) -> Result<()> {
        match token {
            Some(token) => self.authenticate(agent, token),
            None if !self.tokens.contains_key(agent) => Ok(()),
            None => Err("missing or revoked mailbox credential".into()),
        }
    }

    pub fn snapshot(&self) -> Value {
        let inboxes: BTreeMap<_, _> = self
            .inboxes
            .iter()
            .map(|(agent, inbox)| (agent, inbox.len()))
            .collect();
        json!({"inboxes":inboxes,"request_ledger_size":self.messages.len()+self.receipts.len(),
            "active_tokens":self.tokens.values().flatten().count()})
    }

    pub fn legacy_snapshot(&self) -> Value {
        let mut inboxes = BTreeMap::<&str, (usize, usize)>::new();
        for (agent, messages) in &self.inboxes {
            inboxes.entry(agent).or_default().0 = messages.len();
        }
        for message in self.receipts.values().filter(|receipt| !receipt.discarded) {
            inboxes.entry(&message.recipient).or_default().1 += 1;
        }
        let mailboxes: BTreeMap<_, _> = inboxes
            .into_iter()
            .map(|(agent, (pending, acked))| {
                (
                    agent,
                    json!({"total":pending+acked,"pending":pending,"acked":acked}),
                )
            })
            .collect();
        json!({"mailboxes":mailboxes,"total_requests":self.messages.len()+self.receipts.len()})
    }

    pub fn send(
        &mut self,
        contexts: &mut ContextStore,
        sender: &str,
        token: &str,
        request: MailRequest,
    ) -> Result<Message> {
        self.authenticate(sender, token)?;
        self.send_authorized(contexts, sender, request, true)
    }

    pub fn send_authorized(
        &mut self,
        contexts: &mut ContextStore,
        sender: &str,
        mut request: MailRequest,
        grant_refs: bool,
    ) -> Result<Message> {
        let reference_count = request.context_refs.len();
        request.context_refs.sort();
        request.context_refs.dedup();
        let encoded = serde_json::to_vec(&request)?;
        if request.request_id.is_empty()
            || request.request_id.len() > 128
            || request.recipient.trim().is_empty()
            || request.recipient.len() > 128
            || reference_count > 32
            || encoded.len() > 65536
        {
            return Err("invalid mailbox request or payload exceeds limit".into());
        }
        let key = (sender.to_owned(), request.request_id.clone());
        if let Some(existing) = self.messages.get(&key) {
            if existing.request != request {
                return Err("request ID already used for different mailbox content".into());
            }
            return Ok(existing.clone());
        }
        if let Some(ack) = self.receipts.get(&key) {
            let fingerprint: [u8; 32] = Sha256::digest(encoded).into();
            if ack.fingerprint != fingerprint {
                return Err("request ID already used for different mailbox content".into());
            }
            if ack.discarded {
                return Err("mailbox recipient was terminated".into());
            }
            return Ok(Message {
                id: ack.id.clone(),
                sender: sender.to_owned(),
                created_at_ms: ack.created_at_ms,
                delivery_count: ack.delivery_count,
                acked: true,
                request,
            });
        }
        if self
            .inboxes
            .get(&request.recipient)
            .map_or(0, VecDeque::len)
            >= MAX_INBOX
            || self.messages.len() >= MAX_PENDING
        {
            return Err("mailbox capacity exceeded".into());
        }
        if grant_refs && !request.context_refs.is_empty() {
            contexts.grant_refs(&request.context_refs, sender, &request.recipient)?;
        }
        let id = format!("msg_{:x}", Sha256::digest(serde_json::to_vec(&key)?));
        let message = Message {
            id,
            sender: sender.to_owned(),
            created_at_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            delivery_count: 0,
            acked: false,
            request,
        };
        self.inboxes
            .entry(message.request.recipient.clone())
            .or_default()
            .push_back(key.clone());
        self.messages.insert(key, message.clone());
        Ok(message)
    }

    pub fn receive(&mut self, recipient: &str, token: &str, limit: usize) -> Result<Vec<Message>> {
        self.authenticate(recipient, token)?;
        Ok(self.receive_authorized(recipient, limit, true))
    }

    pub fn receive_authorized(
        &mut self,
        recipient: &str,
        limit: usize,
        redeliver: bool,
    ) -> Vec<Message> {
        self.inboxes
            .get(recipient)
            .into_iter()
            .flatten()
            .filter_map(|key| {
                let message = self.messages.get_mut(key).expect("queued message");
                if !redeliver && message.delivery_count > 0 {
                    return None;
                }
                message.delivery_count = message.delivery_count.saturating_add(1);
                Some(message.clone())
            })
            .take(limit.min(MAX_INBOX))
            .collect()
    }

    pub fn ack(&mut self, recipient: &str, token: &str, id: &str) -> Result<bool> {
        self.authenticate(recipient, token)?;
        Ok(self.ack_authorized(recipient, id))
    }

    pub fn ack_authorized(&mut self, recipient: &str, id: &str) -> bool {
        if let Some(inbox) = self.inboxes.get_mut(recipient)
            && let Some(position) = inbox.iter().position(|key| self.messages[key].id == id)
        {
            let key = inbox.remove(position).expect("queued position");
            if inbox.is_empty() {
                self.inboxes.remove(recipient);
            }
            self.finish_delivery(key, false);
            return true;
        }
        self.receipts
            .values()
            .any(|ack| !ack.discarded && ack.id == id && ack.recipient == recipient)
    }

    fn finish_delivery(&mut self, key: (String, String), discarded: bool) {
        let message = self.messages.remove(&key).expect("queued message");
        let encoded = serde_json::to_vec(&message.request).expect("serialized mailbox request");
        self.receipts.insert(
            key.clone(),
            DeliveryReceipt {
                id: message.id,
                recipient: message.request.recipient,
                created_at_ms: message.created_at_ms,
                delivery_count: message.delivery_count,
                fingerprint: Sha256::digest(encoded).into(),
                discarded,
            },
        );
        self.receipt_order.push_back(key);
        if self.receipt_order.len() > MAX_RECEIPTS {
            let oldest = self.receipt_order.pop_front().expect("delivery receipt");
            self.receipts.remove(&oldest);
        }
    }
}
