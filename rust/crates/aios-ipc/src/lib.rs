//! Inter-agent messages and mailbox management.

#![deny(unsafe_code)]

#[cfg(target_os = "linux")]
pub mod unix_fd;

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Condvar, Mutex};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;
use tokio::sync::Notify;
use uuid::Uuid;

const MAX_REQUESTS: usize = 8192;
const ACK_RETENTION: Duration = Duration::from_secs(300);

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

#[derive(Default)]
pub struct Mailboxes {
    credentials: DashMap<String, Credentials>,
    inboxes: DashMap<String, Arc<Mailbox>>,
    ledger: Mutex<Ledger>,
    fail_closed: bool,
}

impl Mailboxes {
    pub fn new(fail_closed: bool) -> Self {
        Self {
            fail_closed,
            ..Self::default()
        }
    }

    pub fn issue(&self, agent: &str, token: String) {
        self.credentials.insert(
            agent.into(),
            Credentials::Issued(Sha256::digest(token.as_bytes()).into()),
        );
    }

    pub fn revoke(&self, agent: &str) {
        self.credentials.insert(agent.into(), Credentials::Revoked);
        if let Some(mailbox) = self.inboxes.get(agent) {
            mailbox.ready.notify_waiters();
        }
    }

    pub fn verify(&self, agent: &str, token: Option<&str>) -> Result<(), String> {
        let credential = self.credentials.get(agent);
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
        let fingerprint = input.fingerprint();
        let slot = loop {
            self.verify(&input.sender, token)
                .map_err(Error::Permission)?;
            let slot = {
                let mut ledger = self.ledger.lock();
                let now = Instant::now();
                ledger.prune(now, false);
                if let Some(existing) = ledger.requests.get(&input.request_id) {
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
                        .insert(input.request_id.clone(), fresh.clone());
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
                self.verify(&input.sender, token)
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
            .entry(input.recipient.clone())
            .or_default()
            .clone();
        let mut reservation = Reservation {
            manager: self,
            request_id: input.request_id.clone(),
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
        let receipt = Arc::new(Receipt {
            fingerprint,
            message_id,
            request_id: input.request_id,
            sender: input.sender,
            recipient: input.recipient,
            refs: input.refs,
            payload_layout: input.payload_layout,
            created_at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs_f64(),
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
        self.verify(recipient, token)?;
        let Some(mailbox) = self.inboxes.get(recipient) else {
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
        self.verify(recipient, token)?;
        let Some(mailbox) = self.inboxes.get(recipient) else {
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
        self.verify(recipient, token)?;
        let mailbox = self
            .inboxes
            .entry(recipient.to_owned())
            .or_default()
            .clone();
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| "Invalid IPC receive deadline".to_owned())?;
        loop {
            let notified = mailbox.ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let messages = self.receive(recipient, limit, include_unacked, token)?;
            if !messages.is_empty() {
                return Ok(messages);
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return Ok(Vec::new());
            }
        }
    }

    pub fn ack(&self, recipient: &str, id: &str, token: Option<&str>) -> Result<bool, String> {
        self.verify(recipient, token)?;
        let acknowledged = self
            .inboxes
            .get(recipient)
            .and_then(|mailbox| mailbox.state.lock().ack(id));
        let now = Instant::now();
        let mut ledger = self.ledger.lock();
        ledger.prune(now, false);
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
}
