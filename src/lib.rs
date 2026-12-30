//! Deterministic committed actor transitions. Call only from the ordered
//! apply loop after checking ownership. No network or clock in the transition.
use std::collections::BTreeMap;

pub const MAX_IMAGE: usize = 32768;
pub const MAX_STATE: usize = 512;

pub trait Actor: Send + Sync + 'static {
    /// Stable across replicas. Change this when the transition or codec changes.
    const SCHEMA: u64;
    fn initial() -> Vec<u8>;
    fn valid(state: &[u8]) -> bool;
    /// Return a new independently owned state. None rejects without consuming the ID.
    fn receive(state: &[u8], message: u64) -> Option<Vec<u8>>;
}

struct Slot {
    schema: u64,
    valid: fn(&[u8]) -> bool,
    receive: fn(&[u8], u64) -> Option<Vec<u8>>,
    initial: Vec<u8>,
    state: Vec<u8>,
    last: u64,
    message: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    Duplicate,
    Rejected,
}

#[derive(Default)]
pub struct Host {
    slots: BTreeMap<u64, Slot>,
    reserved: usize,
}

impl Host {
    /// Reserve worst-case space up front for a restorable image.
    pub fn bind<A: Actor>(&mut self, id: u64) -> bool {
        if id == 0 || A::SCHEMA == 0 || self.slots.contains_key(&id)
            || 8 + self.reserved + 40 + MAX_STATE > MAX_IMAGE {
            return false;
        }
        let state = A::initial();
        if state.len() > MAX_STATE || !A::valid(&state) { return false; }
        self.reserved += 40 + MAX_STATE;
        self.slots.insert(id, Slot {
            schema: A::SCHEMA, valid: A::valid, receive: A::receive,
            initial: state.clone(), state, last: 0, message: 0,
        });
        true
    }

    pub fn state(&self, id: u64) -> Option<&[u8]> {
        Some(&self.slots.get(&id)?.state)
    }

    pub fn deliver(&mut self, id: u64, schema: u64, seq: u64, message: u64) -> Outcome {
        let Some(slot) = self.slots.get_mut(&id) else { return Outcome::Rejected };
        if slot.schema != schema || seq == 0 { return Outcome::Rejected; }
        if seq == slot.last && message == slot.message { return Outcome::Duplicate; }
        if slot.last.checked_add(1) != Some(seq) { return Outcome::Rejected; }
        let Some(next) = (slot.receive)(&slot.state, message) else { return Outcome::Rejected };
        if next.len() > MAX_STATE || !(slot.valid)(&next) { return Outcome::Rejected; }
        slot.state = next;
        slot.last = seq;
        slot.message = message;
        Outcome::Applied
    }

    /// The embedding checkpoint supplies integrity and applied-index binding.
    pub fn image(&self) -> Vec<u8> {
        let mut out = b"ATTOACT1".to_vec();
        for (&id, s) in &self.slots {
            for word in [id, s.schema, s.last, s.message, s.state.len() as u64] {
                out.extend(word.to_be_bytes());
            }
            out.extend(&s.state);
        }
        out
    }

    /// Restore all bindings together. An invalid suffix cannot alter any slot.
    pub fn restore(&mut self, image: &[u8]) -> bool {
        let Some(mut bytes) = image.strip_prefix(b"ATTOACT1") else { return false };
        if image.len() > MAX_IMAGE { return false; }
        let mut restored = Vec::new();
        for (&id, slot) in &self.slots {
            if bytes.len() < 40 { return false; }
            let word = |i: usize| u64::from_be_bytes(bytes[i..i+8].try_into().unwrap());
            let (last, message, len) = (word(16), word(24), word(32));
            if word(0) != id || word(8) != slot.schema || len > MAX_STATE as u64 {
                return false;
            }
            let Some(state) = bytes.get(40..40 + len as usize) else { return false };
            if !(slot.valid)(state) || (last == 0 && (message != 0 || state != slot.initial)) {
                return false;
            }
            restored.push((last, message, state.to_vec()));
            bytes = &bytes[40 + len as usize..];
        }
        if !bytes.is_empty() { return false; }
        for (s, (last, message, state)) in self.slots.values_mut().zip(restored) {
            s.last = last;
            s.message = message;
            s.state = state;
        }
        true
    }
}

pub mod guest;

pub mod virtual_actor;

pub mod mobile;
