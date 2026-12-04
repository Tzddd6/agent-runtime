//! Inter-agent messages and mailbox management.

#![deny(unsafe_code)]

use bytes::Bytes;
use dashmap::{mapref::entry::Entry, DashMap};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, ThreadId};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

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

struct Node {
    receipt: Arc<Receipt>,
    data: Arc<Bytes>,
    prev: Option<usize>,
    next: Option<usize>,
}

#[derive(Default)]
struct Inbox {
    total: usize,
    reservations: usize,
    head: Option<usize>,
    tail: Option<usize>,
    by_id: HashMap<String, usize>,
    nodes: HashMap<usize, Node>,
    /// Keep a small receipt history per mailbox without retaining ACKed payloads.
    history: VecDeque<Arc<Receipt>>,
}

impl Inbox {
    fn push(&mut self, receipt: Arc<Receipt>, data: Arc<Bytes>) {
        let index = self.total;
        self.total += 1;
        if let Some(tail) = self.tail {
            self.nodes.get_mut(&tail).unwrap().next = Some(index);
        } else {
            self.head = Some(index);
        }
        self.by_id.insert(receipt.message_id.clone(), index);
        self.nodes.insert(
            index,
            Node {
                receipt,
                data,
                prev: self.tail,
                next: None,
            },
        );
        self.tail = Some(index);
    }

    fn ack(&mut self, id: &str) -> bool {
        let Some(index) = self.by_id.remove(id) else {
            return false;
        };
        let node = self.nodes.remove(&index).unwrap();
        if let Some(prev) = node.prev {
            self.nodes.get_mut(&prev).unwrap().next = node.next;
        } else {
            self.head = node.next;
        }
        if let Some(next) = node.next {
            self.nodes.get_mut(&next).unwrap().prev = node.prev;
        } else {
            self.tail = node.prev;
        }
        node.receipt.acked.store(true, Ordering::Release);
        if self.history.len() >= 128 {
            self.history.pop_front();
        }
        self.history.push_back(node.receipt);
        true
    }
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
    inbox: Arc<Mutex<Inbox>>,
    has_capacity: bool,
    committed: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            if self.has_capacity {
                self.inbox.lock().unwrap().reservations -= 1;
            }
            self.manager.requests.remove(&self.request_id);
            *self.slot.state.lock().unwrap() = State::Failed;
            self.slot.ready.notify_all();
        }
    }
}

enum Credentials {
    Issued(String),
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
pub struct Mailboxes {
    credentials: DashMap<String, Credentials>,
    inboxes: DashMap<String, Arc<Mutex<Inbox>>>,
    requests: DashMap<String, Arc<RequestSlot>>,
    // Small receipts support idempotency and repeated ACK even after mailbox history rotates.
    receipts: DashMap<String, Arc<Receipt>>,
}

impl Mailboxes {
    pub fn issue(&self, agent: &str, token: String) {
        self.credentials
            .insert(agent.into(), Credentials::Issued(token));
    }
    pub fn revoke(&self, agent: &str) {
        self.credentials.insert(agent.into(), Credentials::Revoked);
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
            (Some(Credentials::Issued(expected)), Some(actual)) if expected == actual => Ok(()),
            (None, None) => Ok(()),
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
            let slot = match self.requests.entry(input.request_id.clone()) {
                Entry::Vacant(entry) => {
                    let fresh = Arc::new(RequestSlot {
                        state: Mutex::new(State::Reserving(thread::current().id())),
                        ready: Condvar::new(),
                    });
                    entry.insert(fresh.clone());
                    break fresh;
                }
                Entry::Occupied(entry) => entry.get().clone(),
            };
            let mut state = slot.state.lock().unwrap();
            while let State::Reserving(owner) = *state {
                if owner == thread::current().id() {
                    return Err(Error::Conflict(
                        "recursive send of in-flight request_id".into(),
                    ));
                }
                state = slot.ready.wait(state).unwrap();
            }
            if let State::Sent(receipt) = &*state {
                self.verify(&input.sender, token)
                    .map_err(Error::Permission)?;
                if receipt.fingerprint != fingerprint {
                    return Err(Error::Conflict(format!(
                        "Idempotency conflict: duplicate request_id '{}' with different payload",
                        input.request_id
                    )));
                }
                return Ok(receipt.view(Arc::new(input.payload)));
            }
            // A failed delegation released its reservation. A retry may now acquire it.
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
            let mut queue = inbox.lock().unwrap();
            if queue.nodes.len() + queue.reservations >= capacity {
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
        let mut queue = inbox.lock().unwrap();
        let receipt_entry = loop {
            let id = format!("msg_{}", &Uuid::new_v4().simple().to_string()[..12]);
            if let Entry::Vacant(entry) = self.receipts.entry(id) {
                break entry;
            }
        };
        let receipt = Arc::new(Receipt {
            fingerprint,
            message_id: receipt_entry.key().clone(),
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
        let message = receipt.view(data);
        receipt_entry.insert(receipt.clone());
        *reservation.slot.state.lock().unwrap() = State::Sent(receipt);
        reservation.committed = true;
        reservation.slot.ready.notify_all();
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
        let mut result = Vec::new();
        if let Some(entry) = self.inboxes.get(recipient) {
            let queue = entry.lock().unwrap();
            let mut current = queue.head;
            while let Some(node) = current.and_then(|index| queue.nodes.get(&index)) {
                current = node.next;
                if !include_unacked && node.receipt.attempts.load(Ordering::Acquire) > 0 {
                    continue;
                }
                node.receipt.attempts.fetch_add(1, Ordering::AcqRel);
                result.push(node.receipt.view(node.data.clone()));
                if result.len() >= limit.max(1) {
                    break;
                }
            }
        }
        Ok(result)
    }

    pub fn ack(&self, recipient: &str, id: &str, token: Option<&str>) -> Result<bool, String> {
        self.verify(recipient, token)?;
        if self
            .inboxes
            .get(recipient)
            .is_some_and(|q| q.lock().unwrap().ack(id))
        {
            return Ok(true);
        }
        Ok(self
            .receipts
            .get(id)
            .is_some_and(|r| r.recipient == recipient && r.acked.load(Ordering::Acquire)))
    }

    pub fn snapshot(&self) -> HashMap<String, (usize, usize)> {
        self.inboxes
            .iter()
            .map(|entry| {
                let q = entry.lock().unwrap();
                (entry.key().clone(), (q.total, q.nodes.len()))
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
