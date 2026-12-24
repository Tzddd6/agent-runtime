// Dependencies include bytes, dashmap, tokio. See THIRD_PARTY_NOTICES.md.
//! Inter-agent messages and mailbox management.
#![deny(unsafe_code)]

#[cfg(target_os = "linux")]
pub mod unix_fd;

use aios_proto::MemfdContextHandle;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;
use tokio::sync::Notify;
use uuid::Uuid;

const MAX_REQUESTS: usize = 8192;
const ACK_RETENTION: Duration = Duration::from_secs(300);

fn normalize_tenant(tenant_id: &str) -> &str {
    let trimmed = tenant_id.trim();
    if trimmed.is_empty() {
        "default"
    } else {
        trimmed
    }
}

fn validate_scoped_part(label: &str, value: &str) -> Result<(), String> {
    if value.is_empty() || value.contains('\0') {
        return Err(format!("Invalid IPC {label} identifier"));
    }
    Ok(())
}

fn scoped_agent_key(tenant_id: &str, agent: &str) -> String {
    let tenant = normalize_tenant(tenant_id);
    if tenant == "default" {
        agent.to_owned()
    } else {
        format!("{tenant}\0{agent}")
    }
}

fn scoped_request_key(tenant_id: &str, request_id: &str) -> String {
    let tenant = normalize_tenant(tenant_id);
    if tenant == "default" {
        request_id.to_owned()
    } else {
        format!("{tenant}\0{request_id}")
    }
}

pub struct Envelope {
    pub sender: String,
    pub recipient: String,
    /// Canonical JSON bytes supplied by the protocol layer.
    pub payload: Bytes,
    /// Optional SDK container layout. Idempotency uses only the canonical payload.
    pub payload_layout: Bytes,
    pub request_id: String,
    pub refs: Vec<String>,
}

impl Envelope {
    fn fingerprint(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        let mut field = |bytes: &[u8]| {
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
        };
        field(self.sender.as_bytes());
        field(self.recipient.as_bytes());
        field(&self.payload);
        let mut refs: Vec<_> = self.refs.iter().collect();
        refs.sort_unstable();
        for reference in refs {
            field(reference.as_bytes());
        }
        hash.finalize().into()
    }
}

pub struct Receipt {
    fingerprint: [u8; 32],
    pub message_id: String,
    pub request_id: String,
    pub sender: String,
    pub recipient: String,
    pub refs: Vec<String>,
    pub payload_layout: Bytes,
    pub handle: Option<MemfdContextHandle>,
    pub created_at: f64,
    acked: AtomicBool,
    attempts: AtomicUsize,
}

pub struct Message {
    pub receipt: Arc<Receipt>,
    pub payload: Arc<Bytes>,
    pub acked: bool,
    pub deliveries: usize,
}

impl Receipt {
    fn view(self: &Arc<Self>, payload: Arc<Bytes>) -> Message {
        Message {
            receipt: self.clone(),
            payload,
            acked: self.acked.load(Ordering::Acquire),
            deliveries: self.attempts.load(Ordering::Acquire),
        }
    }
}

struct PendingMessage {
    receipt: Arc<Receipt>,
    data: Arc<Bytes>,
}

#[derive(Default)]
struct Inbox {
    total: usize,
    reservations: usize,
    order: VecDeque<String>,
    pending: HashMap<String, PendingMessage>,
}

impl Inbox {
    fn push(&mut self, receipt: Arc<Receipt>, data: Arc<Bytes>) {
        self.total = self.total.saturating_add(1);
        self.order.push_back(receipt.message_id.clone());
        self.pending
            .insert(receipt.message_id.clone(), PendingMessage { receipt, data });
    }

    fn ack(&mut self, id: &str) -> Option<Arc<Receipt>> {
        let message = self.pending.remove(id)?;
        while self
            .order
            .front()
            .is_some_and(|head| !self.pending.contains_key(head))
        {
            self.order.pop_front();
        }
        if self.order.len() > self.pending.len().saturating_mul(2).saturating_add(32) {
            self.order.retain(|id| self.pending.contains_key(id));
        }
        message.receipt.acked.store(true, Ordering::Release);
        Some(message.receipt)
    }
}

#[derive(Default)]
struct Mailbox {
    state: Mutex<Inbox>,
    ready: Notify,
}

enum State {
    Reserving(ThreadId),
    Failed,
    Sent(Arc<Receipt>),
}

struct RequestSlot {
    state: Mutex<State>,
    ready: Condvar,
}

/// A failed or unwinding external grant releases both the slot and inbox capacity.
struct Reservation<'a> {
    manager: &'a Mailboxes,
    request_id: String,
    slot: Arc<RequestSlot>,
    inbox: Arc<Mailbox>,
    has_capacity: bool,
    committed: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            if self.has_capacity {
                self.inbox.state.lock().reservations -= 1;
            }
            self.manager.ledger.lock().requests.remove(&self.request_id);
            *self.slot.state.lock() = State::Failed;
            self.slot.ready.notify_all();
        }
    }
}

enum Credentials {
    Issued([u8; 32]),
    Revoked,
}

#[derive(Debug)]
pub enum Error<E = ()> {
    Permission(String),
    Conflict(String),
    Full(String),
    Delegate(E),
}

#[derive(Default)]
struct Ledger {
    requests: HashMap<String, Arc<RequestSlot>>,
    receipts: HashMap<String, Arc<Receipt>>,
    acknowledged: HashMap<String, Instant>,
    recency: BTreeSet<(Instant, String)>,
}

impl Ledger {
    fn touch_acknowledged(&mut self, receipt: &Receipt, now: Instant) {
        if !self.receipts.contains_key(&receipt.message_id) {
            return;
        }
        let id = receipt.message_id.clone();
        if let Some(previous) = self.acknowledged.insert(id.clone(), now) {
            self.recency.remove(&(previous, id.clone()));
        }
        self.recency.insert((now, id));
    }

    fn prune(&mut self, now: Instant, need_room: bool) {
        while let Some((last, _)) = self.recency.first() {
            if now.saturating_duration_since(*last) < ACK_RETENTION
                && (!need_room || self.requests.len() < MAX_REQUESTS)
            {
                break;
            }
            if let Some((_, id)) = self.recency.pop_first() {
                self.acknowledged.remove(&id);
                if let Some(receipt) = self.receipts.remove(&id) {
                    self.requests.remove(&receipt.request_id);
                }
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
enum WalRecord {
    Issue {
        scoped_key: String,
        hash: [u8; 32],
    },
    Revoke {
        scoped_key: String,
    },
    Send {
        tenant_id: String,
        message_id: String,
        request_id: String,
        scoped_request_id: String,
        sender: String,
        recipient: String,
        scoped_recipient: String,
        fingerprint: [u8; 32],
        payload: Vec<u8>,
        payload_layout: Vec<u8>,
        refs: Vec<String>,
        handle: Option<MemfdContextHandle>,
        created_at: f64,
    },
    Ack {
        scoped_recipient: String,
        message_id: String,
    },
}

#[derive(Default)]
pub struct Mailboxes {
    credentials: DashMap<String, Credentials>,
    inboxes: DashMap<String, Arc<Mailbox>>,
    ledger: Mutex<Ledger>,
    wal: Option<Mutex<File>>,
    fail_closed: bool,
}

impl Mailboxes {
    pub fn new(fail_closed: bool) -> Self {
        Self {
            fail_closed,
            ..Self::default()
        }
    }

    /// Opens or recovers a durable WAL-backed mailbox store for disconnect/restart recovery.
    pub fn open_durable(wal_path: impl Into<PathBuf>, fail_closed: bool) -> io::Result<Self> {
        let path = wal_path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut mailboxes = Self::new(fail_closed);
        if path.exists() {
            let file = File::open(&path)?;
            let mut reader = BufReader::new(file);
            let mut line = String::new();
            while reader.read_line(&mut line)? > 0 {
                let trimmed = line.trim();
                if !trimmed.is_empty() {
                    if let Ok(rec) = serde_json::from_str::<WalRecord>(trimmed) {
                        mailboxes.replay_wal_record(rec);
                    }
                }
                line.clear();
            }
        }
        let append = OpenOptions::new().create(true).append(true).open(&path)?;
        mailboxes.wal = Some(Mutex::new(append));
        Ok(mailboxes)
    }

    fn replay_wal_record(&mut self, record: WalRecord) {
        match record {
            WalRecord::Issue { scoped_key, hash } => {
                self.credentials
                    .insert(scoped_key, Credentials::Issued(hash));
            }
            WalRecord::Revoke { scoped_key } => {
                self.credentials.insert(scoped_key, Credentials::Revoked);
            }
            WalRecord::Send {
                tenant_id: _,
                message_id,
                request_id,
                scoped_request_id,
                sender,
                recipient,
                scoped_recipient,
                fingerprint,
                payload,
                payload_layout,
                refs,
                handle,
                created_at,
            } => {
                let inbox = self.inboxes.entry(scoped_recipient).or_default().clone();
                let receipt = Arc::new(Receipt {
                    fingerprint,
                    message_id: message_id.clone(),
                    request_id,
                    sender,
                    recipient,
                    refs,
                    payload_layout: Bytes::from(payload_layout),
                    handle,
                    created_at,
                    acked: AtomicBool::new(false),
                    attempts: AtomicUsize::new(0),
                });
                let data = Arc::new(Bytes::from(payload));
                inbox.state.lock().push(receipt.clone(), data);
                let mut ledger = self.ledger.lock();
                ledger.receipts.insert(message_id, receipt.clone());
                let slot = Arc::new(RequestSlot {
                    state: Mutex::new(State::Sent(receipt)),
                    ready: Condvar::new(),
                });
                ledger.requests.insert(scoped_request_id, slot);
            }
            WalRecord::Ack {
                scoped_recipient,
                message_id,
            } => {
                if let Some(mailbox) = self.inboxes.get(&scoped_recipient) {
                    if let Some(receipt) = mailbox.state.lock().ack(&message_id) {
                        self.ledger
                            .lock()
                            .touch_acknowledged(&receipt, Instant::now());
                    }
                }
            }
        }
    }

    fn append_wal(&self, record: &WalRecord) -> io::Result<()> {
        let Some(wal) = self.wal.as_ref() else {
            return Ok(());
        };
        let mut guard = wal.lock();
        let line = serde_json::to_string(record).map_err(io::Error::other)?;
        writeln!(*guard, "{line}")?;
        guard.sync_data()
    }

    pub fn issue(&self, agent: &str, token: String) {
        self.issue_scoped("default", agent, token);
    }

    pub fn issue_scoped(&self, tenant_id: &str, agent: &str, token: String) {
        let key = scoped_agent_key(tenant_id, agent);
        let hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let _ = self.append_wal(&WalRecord::Issue {
            scoped_key: key.clone(),
            hash,
        });
        self.credentials.insert(key, Credentials::Issued(hash));
    }

    pub fn revoke(&self, agent: &str) {
        self.revoke_scoped("default", agent);
    }

    pub fn revoke_scoped(&self, tenant_id: &str, agent: &str) {
        let key = scoped_agent_key(tenant_id, agent);
        let _ = self.append_wal(&WalRecord::Revoke {
            scoped_key: key.clone(),
        });
        self.credentials.insert(key.clone(), Credentials::Revoked);
        if let Some(mailbox) = self.inboxes.get(&key) {
            mailbox.ready.notify_waiters();
        }
    }

    pub fn verify(&self, agent: &str, token: Option<&str>) -> Result<(), String> {
        self.verify_scoped("default", agent, token)
    }

    pub fn verify_scoped(
        &self,
        tenant_id: &str,
        agent: &str,
        token: Option<&str>,
    ) -> Result<(), String> {
        if normalize_tenant(tenant_id) != "default" {
            validate_scoped_part("tenant", tenant_id)?;
            validate_scoped_part("agent", agent)?;
        }
        let key = scoped_agent_key(tenant_id, agent);
        let credential = self.credentials.get(&key);
        match (credential.as_deref(), token) {
            (Some(Credentials::Revoked), _) => {
                Err(format!("IPC token revoked for agent '{agent}'"))
            }
            (Some(Credentials::Issued(_)), None) => {
                Err(format!("Missing IPC token for agent '{agent}'"))
            }
            (Some(Credentials::Issued(expected)), Some(actual))
                if bool::from(
                    expected
                        .as_slice()
                        .ct_eq(Sha256::digest(actual.as_bytes()).as_ref()),
                ) =>
            {
                Ok(())
            }
            (None, None) if !self.fail_closed => Ok(()),
            _ => Err(format!("Invalid or revoked IPC token for agent '{agent}'")),
        }
    }

    pub fn send<E>(
        &self,
        input: Envelope,
        token: Option<&str>,
        capacity: usize,
        delegate: impl FnOnce() -> Result<(), E>,
    ) -> Result<Message, Error<E>> {
        self.send_inner("default", input, None, token, capacity, delegate)
    }

    pub fn send_scoped<E>(
        &self,
        tenant_id: &str,
        input: Envelope,
        token: Option<&str>,
        capacity: usize,
        delegate: impl FnOnce() -> Result<(), E>,
    ) -> Result<Message, Error<E>> {
        self.send_inner(tenant_id, input, None, token, capacity, delegate)
    }

    pub fn send_with_handle<E>(
        &self,
        tenant_id: &str,
        input: Envelope,
        handle: MemfdContextHandle,
        token: Option<&str>,
        capacity: usize,
        delegate: impl FnOnce() -> Result<(), E>,
    ) -> Result<Message, Error<E>> {
        self.send_inner(tenant_id, input, Some(handle), token, capacity, delegate)
    }

    fn send_inner<E>(
        &self,
        tenant_id: &str,
        input: Envelope,
        handle: Option<MemfdContextHandle>,
        token: Option<&str>,
        capacity: usize,
        delegate: impl FnOnce() -> Result<(), E>,
    ) -> Result<Message, Error<E>> {
        if normalize_tenant(tenant_id) != "default" {
            validate_scoped_part("tenant", tenant_id).map_err(Error::Permission)?;
            validate_scoped_part("sender", &input.sender).map_err(Error::Permission)?;
            validate_scoped_part("recipient", &input.recipient).map_err(Error::Permission)?;
        }
        let scoped_sender = scoped_agent_key(tenant_id, &input.sender);
        let scoped_recipient = scoped_agent_key(tenant_id, &input.recipient);
        let scoped_req = scoped_request_key(tenant_id, &input.request_id);
        let _ = scoped_sender;
        let fingerprint = input.fingerprint();
        let slot = loop {
            self.verify_scoped(tenant_id, &input.sender, token)
                .map_err(Error::Permission)?;
            let slot = {
                let mut ledger = self.ledger.lock();
                let now = Instant::now();
                ledger.prune(now, false);
                if let Some(existing) = ledger.requests.get(&scoped_req) {
                    existing.clone()
                } else {
                    ledger.prune(now, true);
                    if ledger.requests.len() >= MAX_REQUESTS {
                        return Err(Error::Full("IPC request ledger is full".into()));
                    }
                    let fresh = Arc::new(RequestSlot {
                        state: Mutex::new(State::Reserving(thread::current().id())),
                        ready: Condvar::new(),
                    });
                    ledger
                        .requests
                        .insert(scoped_req.clone(), fresh.clone());
                    break fresh;
                }
            };
            let mut state = slot.state.lock();
            while let State::Reserving(owner) = *state {
                if owner == thread::current().id() {
                    return Err(Error::Conflict(
                        "recursive send of in-flight request_id".into(),
                    ));
                }
                slot.ready.wait(&mut state);
            }
            if let State::Sent(receipt) = &*state {
                let receipt = receipt.clone();
                drop(state);
                self.verify_scoped(tenant_id, &input.sender, token)
                    .map_err(Error::Permission)?;
                if receipt.fingerprint != fingerprint {
                    return Err(Error::Conflict(format!(
                        "Idempotency conflict: duplicate request_id '{}' with different payload",
                        input.request_id
                    )));
                }
                if receipt.acked.load(Ordering::Acquire) {
                    self.ledger
                        .lock()
                        .touch_acknowledged(&receipt, Instant::now());
                }
                return Ok(receipt.view(Arc::new(input.payload)));
            }
            // A failed delegation released its reservation. A retry may acquire it.
        };
        let inbox = self
            .inboxes
            .entry(scoped_recipient.clone())
            .or_default()
            .clone();
        let mut reservation = Reservation {
            manager: self,
            request_id: scoped_req.clone(),
            slot,
            inbox: inbox.clone(),
            has_capacity: false,
            committed: false,
        };
        {
            let mut queue = inbox.state.lock();
            if queue.pending.len() + queue.reservations >= capacity {
                return Err(Error::Full(format!(
                    "Mailbox full for recipient agent '{}'",
                    input.recipient
                )));
            }
            queue.reservations += 1;
            reservation.has_capacity = true;
        }
        // No mailbox, token, or ledger locks span the external ContextStore transaction.
        delegate().map_err(Error::Delegate)?;
        let mut queue = inbox.state.lock();
        let mut ledger = self.ledger.lock();
        let message_id = loop {
            let id = format!("msg_{}", &Uuid::new_v4().simple().to_string()[..12]);
            if !ledger.receipts.contains_key(&id) {
                break id;
            }
        };
        let created_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        let wal_rec = WalRecord::Send {
            tenant_id: normalize_tenant(tenant_id).to_owned(),
            message_id: message_id.clone(),
            request_id: input.request_id.clone(),
            scoped_request_id: scoped_req,
            sender: input.sender.clone(),
            recipient: input.recipient.clone(),
            scoped_recipient: scoped_recipient.clone(),
            fingerprint,
            payload: input.payload.to_vec(),
            payload_layout: input.payload_layout.to_vec(),
            refs: input.refs.clone(),
            handle: handle.clone(),
            created_at,
        };
        if let Err(err) = self.append_wal(&wal_rec) {
            return Err(Error::Full(format!("IPC WAL write failed: {err}")));
        }
        let receipt = Arc::new(Receipt {
            fingerprint,
            message_id,
            request_id: input.request_id,
            sender: input.sender,
            recipient: input.recipient,
            refs: input.refs,
            payload_layout: input.payload_layout,
            handle,
            created_at,
            acked: AtomicBool::new(false),
            attempts: AtomicUsize::new(0),
        });
        let data = Arc::new(input.payload);
        queue.reservations -= 1;
        reservation.has_capacity = false;
        queue.push(receipt.clone(), data.clone());
        ledger
            .receipts
            .insert(receipt.message_id.clone(), receipt.clone());
        let message = receipt.view(data);
        *reservation.slot.state.lock() = State::Sent(receipt);
        reservation.committed = true;
        reservation.slot.ready.notify_all();
        drop(ledger);
        drop(queue);
        inbox.ready.notify_waiters();
        Ok(message)
    }

    pub fn receive(
        &self,
        recipient: &str,
        limit: usize,
        include_unacked: bool,
        token: Option<&str>,
    ) -> Result<Vec<Message>, String> {
        self.receive_scoped("default", recipient, limit, include_unacked, token)
    }

    pub fn receive_scoped(
        &self,
        tenant_id: &str,
        recipient: &str,
        limit: usize,
        include_unacked: bool,
        token: Option<&str>,
    ) -> Result<Vec<Message>, String> {
        self.verify_scoped(tenant_id, recipient, token)?;
        let scoped_recipient = scoped_agent_key(tenant_id, recipient);
        let Some(mailbox) = self.inboxes.get(&scoped_recipient) else {
            return Ok(Vec::new());
        };
        let queue = mailbox.state.lock();
        let messages = queue
            .order
            .iter()
            .filter_map(|id| queue.pending.get(id))
            .filter(|message| {
                include_unacked || message.receipt.attempts.load(Ordering::Acquire) == 0
            })
            .take(limit.max(1))
            .map(|message| {
                message.receipt.attempts.fetch_add(1, Ordering::AcqRel);
                message.receipt.view(message.data.clone())
            })
            .collect();
        Ok(messages)
    }

    pub fn receive_reference(
        &self,
        recipient: &str,
        reference: &str,
        token: Option<&str>,
    ) -> Result<Option<Message>, String> {
        self.receive_reference_scoped("default", recipient, reference, token)
    }

    pub fn receive_reference_scoped(
        &self,
        tenant_id: &str,
        recipient: &str,
        reference: &str,
        token: Option<&str>,
    ) -> Result<Option<Message>, String> {
        self.verify_scoped(tenant_id, recipient, token)?;
        let scoped_recipient = scoped_agent_key(tenant_id, recipient);
        let Some(mailbox) = self.inboxes.get(&scoped_recipient) else {
            return Ok(None);
        };
        let queue = mailbox.state.lock();
        let message = queue
            .order
            .iter()
            .filter_map(|id| queue.pending.get(id))
            .find(|message| message.receipt.refs.iter().any(|value| value == reference));
        Ok(message.map(|message| {
            message.receipt.attempts.fetch_add(1, Ordering::AcqRel);
            message.receipt.view(message.data.clone())
        }))
    }

    pub async fn receive_wait(
        &self,
        recipient: &str,
        limit: usize,
        include_unacked: bool,
        token: Option<&str>,
        timeout: Duration,
    ) -> Result<Vec<Message>, String> {
        self.receive_wait_scoped("default", recipient, limit, include_unacked, token, timeout)
            .await
    }

    pub async fn receive_wait_scoped(
        &self,
        tenant_id: &str,
        recipient: &str,
        limit: usize,
        include_unacked: bool,
        token: Option<&str>,
        timeout: Duration,
    ) -> Result<Vec<Message>, String> {
        self.verify_scoped(tenant_id, recipient, token)?;
        let scoped_recipient = scoped_agent_key(tenant_id, recipient);
        let mailbox = self
            .inboxes
            .entry(scoped_recipient)
            .or_default()
            .clone();
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| "Invalid IPC receive deadline".to_owned())?;
        loop {
            let notified = mailbox.ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let messages =
                self.receive_scoped(tenant_id, recipient, limit, include_unacked, token)?;
            if !messages.is_empty() {
                return Ok(messages);
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return Ok(Vec::new());
            }
        }
    }

    pub fn ack(&self, recipient: &str, id: &str, token: Option<&str>) -> Result<bool, String> {
        self.ack_scoped("default", recipient, id, token)
    }

    pub fn ack_scoped(
        &self,
        tenant_id: &str,
        recipient: &str,
        id: &str,
        token: Option<&str>,
    ) -> Result<bool, String> {
        self.verify_scoped(tenant_id, recipient, token)?;
        let scoped_recipient = scoped_agent_key(tenant_id, recipient);
        let acknowledged = self
            .inboxes
            .get(&scoped_recipient)
            .and_then(|mailbox| mailbox.state.lock().ack(id));
        let now = Instant::now();
        let mut ledger = self.ledger.lock();
        ledger.prune(now, false);
        let newly_acked = acknowledged.is_some();
        let receipt = acknowledged.or_else(|| {
            ledger
                .receipts
                .get(id)
                .filter(|receipt| {
                    receipt.recipient == recipient && receipt.acked.load(Ordering::Acquire)
                })
                .cloned()
        });
        if let Some(receipt) = receipt {
            ledger.touch_acknowledged(&receipt, now);
            if newly_acked {
                self.append_wal(&WalRecord::Ack {
                    scoped_recipient,
                    message_id: id.to_owned(),
                })
                .map_err(|e| format!("IPC WAL ack failed: {e}"))?;
            }
            return Ok(true);
        }
        Ok(false)
    }

    pub fn snapshot(&self) -> HashMap<String, (usize, usize)> {
        self.inboxes
            .iter()
            .map(|entry| {
                let queue = entry.state.lock();
                (entry.key().clone(), (queue.total, queue.pending.len()))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    fn envelope(request: &str) -> Envelope {
        Envelope {
            sender: "source".into(),
            recipient: "dest".into(),
            request_id: request.into(),
            payload: Bytes::from_static(br#"{"ok":true}"#),
            payload_layout: Bytes::new(),
            refs: vec!["context".into()],
        }
    }

    #[test]
    fn failed_grant_is_invisible_and_releases_capacity_and_request_id() {
        let broker = Mailboxes::default();
        let denied = broker.send(envelope("req"), None, 1, || Err("denied"));
        assert!(matches!(denied, Err(Error::Delegate("denied"))));
        assert!(broker.receive("dest", 1, true, None).unwrap().is_empty());
        let msg = broker
            .send(envelope("req"), None, 1, || Ok::<_, ()>(()))
            .unwrap();
        assert!(broker.ack("dest", &msg.receipt.message_id, None).unwrap());
        let replay = broker
            .send(envelope("req"), None, 1, || Err("grant must not run"))
            .unwrap();
        assert!(replay.acked);
        let mut changed = envelope("req");
        changed.payload = Bytes::from_static(b"null");
        assert!(matches!(
            broker.send(changed, None, 1, || Ok::<_, ()>(())),
            Err(Error::Conflict(_))
        ));
    }

    #[test]
    fn concurrent_duplicates_delegate_once_and_return_the_same_message() {
        let broker = Mailboxes::default();
        let start = Barrier::new(8);
        let grants = AtomicUsize::new(0);
        let messages = thread::scope(|s| {
            let sends: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        start.wait();
                        broker
                            .send(envelope("req"), None, 1, || {
                                grants.fetch_add(1, Ordering::Relaxed);
                                Ok::<_, ()>(())
                            })
                            .unwrap()
                    })
                })
                .collect();
            sends
                .into_iter()
                .map(|s| s.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(grants.load(Ordering::Relaxed), 1);
        assert!(messages
            .iter()
            .all(|m| m.receipt.message_id == messages[0].receipt.message_id));
        let first = broker.receive("dest", 1, true, None).unwrap();
        assert_eq!(first[0].deliveries, 1);
        assert!(broker.receive("dest", 1, false, None).unwrap().is_empty());
        assert_eq!(
            broker.receive("dest", 1, true, None).unwrap()[0].deliveries,
            2
        );
    }

    #[test]
    fn unwinding_grant_leaves_a_retryable_request() {
        let broker = Mailboxes::default();
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = broker.send(envelope("req"), None, 1, || -> Result<(), ()> {
                panic!("injected grant panic")
            });
        }))
        .is_err());
        assert!(broker.receive("dest", 1, true, None).unwrap().is_empty());
        assert!(broker
            .send(envelope("req"), None, 1, || Ok::<_, ()>(()))
            .is_ok());
    }

    #[test]
    fn redelivery_uses_the_first_send_container_layout() {
        let broker = Mailboxes::default();
        let mut original = envelope("req");
        original.payload_layout = Bytes::from_static(b"first-layout");
        let msg = broker.send(original, None, 1, || Ok::<_, ()>(())).unwrap();
        assert!(broker.ack("dest", &msg.receipt.message_id, None).unwrap());
        let replay = broker
            .send(envelope("req"), None, 1, || Err("must not re-grant"))
            .unwrap();
        assert_eq!(replay.receipt.payload_layout.as_ref(), b"first-layout");
    }

    #[test]
    fn acknowledgements_unlink_middle_nodes_and_release_payload_bytes() {
        let broker = Mailboxes::default();
        let ids: Vec<_> = (0..4)
            .map(|i| {
                broker
                    .send(envelope(&i.to_string()), None, 4, || Ok::<_, ()>(()))
                    .unwrap()
            })
            .collect();
        let retired = Arc::downgrade(&ids[1].payload);
        let middle = ids[1].receipt.message_id.clone();
        assert!(broker.ack("dest", &middle, None).unwrap());
        let order: Vec<_> = broker
            .receive("dest", 5, true, None)
            .unwrap()
            .iter()
            .map(|m| m.receipt.request_id.clone())
            .collect();
        assert_eq!(order, ["0", "2", "3"]);
        drop(ids);
        assert!(retired.upgrade().is_none());
        assert!(broker.ack("dest", &middle, None).unwrap());
        broker.issue("source", "old".into());
        broker.revoke("source");
        for token in [None, Some("old"), Some("unknown")] {
            assert!(broker.verify("source", token).is_err());
        }
    }

    #[test]
    fn tenant_isolation_durable_wal_recovery_and_thousand_messages() {
        let dir = tempfile::tempdir().unwrap();
        let wal = dir.path().join("ipc.wal");
        let broker = Mailboxes::open_durable(&wal, true).unwrap();
        broker.issue_scoped("tenant_a", "source", "tok_a".into());
        broker.issue_scoped("tenant_a", "dest", "tok_dest_a".into());
        broker.issue_scoped("tenant_b", "dest", "tok_dest_b".into());

        // Cross-tenant token use or read is rejected.
        assert!(matches!(
            broker.send_scoped("tenant_b", envelope("r1"), Some("tok_a"), 16, || Ok::<_, ()>(())),
            Err(Error::Permission(_))
        ));
        let handle = MemfdContextHandle {
            ctx_id: "ctx_123".into(),
            sha256: "abc".into(),
            byte_len: 4096,
            sealed: true,
            owner_agent: "source".into(),
            fd_passing_supported: true,
            created_at: 1.0,
        };
        let sent = broker
            .send_with_handle(
                "tenant_a",
                envelope("r-handle"),
                handle,
                Some("tok_a"),
                16,
                || Ok::<_, ()>(()),
            )
            .unwrap();
        assert_eq!(sent.receipt.handle.as_ref().unwrap().ctx_id, "ctx_123");

        // Receive without ack (simulating client disconnect), then reopen durable broker.
        let before_crash = broker
            .receive_scoped("tenant_a", "dest", 4, true, Some("tok_dest_a"))
            .unwrap();
        assert_eq!(before_crash.len(), 1);
        drop(broker);

        let reopened = Mailboxes::open_durable(&wal, true).unwrap();
        // Issued credentials survive reopen without needing manual re-issue, and revocations persist.
        reopened.issue_scoped("tenant_a", "revoked_src", "tok_rev".into());
        reopened.revoke_scoped("tenant_a", "revoked_src");
        drop(reopened);

        let reopened = Mailboxes::open_durable(&wal, true).unwrap();
        assert!(reopened
            .verify_scoped("tenant_a", "revoked_src", Some("tok_rev"))
            .is_err());
        assert!(reopened
            .verify_scoped("tenant_a", "source", Some("tok_a"))
            .is_ok());
        assert!(reopened
            .verify_scoped("tenant_a", "dest", Some("tok_dest_a"))
            .is_ok());
        reopened.issue_scoped("tenant_b", "dest", "tok_dest_b".into());
        // Tenant B cannot see tenant A's recovered message.
        assert!(reopened
            .receive_scoped("tenant_b", "dest", 4, true, Some("tok_dest_b"))
            .unwrap()
            .is_empty());
        // Tenant A recovers unacked message and deduplicates re-sent request_id.
        let redelivered = reopened
            .receive_scoped("tenant_a", "dest", 4, false, Some("tok_dest_a"))
            .unwrap();
        assert_eq!(redelivered.len(), 1);
        assert_eq!(
            redelivered[0].receipt.message_id,
            sent.receipt.message_id
        );
        let dedup = reopened
            .send_scoped(
                "tenant_a",
                envelope("r-handle"),
                Some("tok_a"),
                16,
                || Err("must not re-delegate"),
            )
            .unwrap();
        assert_eq!(dedup.receipt.message_id, sent.receipt.message_id);
        assert!(reopened
            .ack_scoped(
                "tenant_a",
                "dest",
                &sent.receipt.message_id,
                Some("tok_dest_a")
            )
            .unwrap());

        // 1,200 high-throughput messages in-memory.
        let fast = Mailboxes::new(true);
        fast.issue_scoped("t1", "source", "s".into());
        fast.issue_scoped("t1", "dest", "d".into());
        let start = Instant::now();
        for i in 0..1200 {
            let m = fast
                .send_scoped(
                    "t1",
                    envelope(&format!("bulk-{i}")),
                    Some("s"),
                    1500,
                    || Ok::<_, ()>(()),
                )
                .unwrap();
            let got = fast
                .receive_scoped("t1", "dest", 1, false, Some("d"))
                .unwrap();
            assert_eq!(got.len(), 1);
            assert!(fast
                .ack_scoped("t1", "dest", &m.receipt.message_id, Some("d"))
                .unwrap());
        }
        assert!(start.elapsed() < Duration::from_secs(2));
    }
}
