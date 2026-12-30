//! Lazy durable actors. Hot state is a replaceable cache. The image and
//! accepted delivery sequence are independent of activation and passivation.
use crate::{Actor, Host, Outcome};
use std::{collections::BTreeMap, marker::PhantomData};

pub struct Virtual<A> {
    records: BTreeMap<u64, Vec<u8>>,
    active: Option<(u64, Host)>,
    marker: PhantomData<A>,
}

const LIMIT: usize = 32768;

impl<A: Actor> Default for Virtual<A> {
    fn default() -> Self {
        Self { records: BTreeMap::new(), active: None, marker: PhantomData }
    }
}

impl<A: Actor> Virtual<A> {
    fn activate(&self, id: u64) -> Option<Host> {
        let mut h = Host::default();
        if !h.bind::<A>(id) { return None; }
        if let Some(bytes) = self.records.get(&id) {
            if !h.restore(bytes) { return None; }
        }
        Some(h)
    }

    pub fn passivate(&mut self) { self.active = None; }

    pub fn state(&self, id: u64) -> Option<Vec<u8>> {
        self.records.get(&id)?;
        Some(self.activate(id)?.state(id)?.to_vec())
    }

    pub fn ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.records.keys().copied()
    }

    pub fn deliver(&mut self, id: u64, sequence: u64, message: u64) -> Outcome {
        let mut host = match self.active.take() {
            Some((key, host)) if key == id => host,
            _ => match self.activate(id) {
                Some(h) => h,
                None => return Outcome::Rejected,
            },
        };
        let result = host.deliver(id, A::SCHEMA, sequence, message);
        if result == Outcome::Applied {
            let image = host.image();
            let others: usize = self.records.iter().filter(|(key, _)| **key != id)
                .map(|(_, b)| 12 + b.len()).sum();
            if 8 + others + 12 + image.len() > LIMIT { return Outcome::Rejected; }
            self.records.insert(id, image);
        }
        self.active = Some((id, host));
        result
    }

    pub fn image(&self) -> Vec<u8> {
        let mut out = b"ATTOVIR1".to_vec();
        for (key, record) in &self.records {
            out.extend(key.to_be_bytes());
            out.extend((record.len() as u32).to_be_bytes());
            out.extend(record);
        }
        out
    }

    /// The enclosing durable checkpoint supplies integrity and an applied index.
    pub fn restore(&mut self, image: &[u8]) -> bool {
        if image.len() > LIMIT { return false; }
        let Some(mut body) = image.strip_prefix(b"ATTOVIR1") else { return false };
        let mut next = Self::default();
        let mut last = 0;
        while !body.is_empty() {
            if body.len() < 12 { return false; }
            let id = u64::from_be_bytes(body[..8].try_into().unwrap());
            let len = u32::from_be_bytes(body[8..12].try_into().unwrap()) as usize;
            body = &body[12..];
            if id <= last || len > body.len() { return false; }
            let (record, rest) = body.split_at(len);
            next.records.insert(id, record.to_vec());
            let Some(h) = next.activate(id) else { return false };
            if h.slots[&id].last == 0 { return false; }
            last = id;
            body = rest;
        }
        *self = next;
        true
    }
}

impl<A: Actor> Virtual<A> {
    /// A canonical single-key image including the last accepted delivery.
    /// Authority to publish it must come from a committed source barrier.
    pub fn export_one(&self, id: u64) -> Option<Vec<u8>> {
        let mut single = Self::default();
        single.records.insert(id, self.records.get(&id)?.clone());
        Some(single.image())
    }

    /// Fail closed on collisions, foreign keys, invalid schemas and exhaustion.
    /// The destination never inherits the source's activation cache.
    pub fn install_one(&mut self, id: u64, image: &[u8]) -> bool {
        if self.records.contains_key(&id) || image.len() > LIMIT { return false; }
        let mut single = Self::default();
        if !single.restore(image) || single.records.len() != 1 { return false; }
        let Some(record) = single.records.remove(&id) else { return false };
        let used: usize = self.records.values().map(|r| 12 + r.len()).sum();
        if used + image.len() > LIMIT { return false; }
        self.passivate();
        self.records.insert(id, record);
        true
    }
}

#[test]
fn record_transfer_preserves_receipts_and_rejects_overwrite() {
    use crate::guest::{Program, Reducer};
    struct Fold;
    impl Program for Fold {
        const SCHEMA: u64 = 701;
        const SOURCE: &'static str = include_str!("../guests/fold.atto");
    }
    let mut src = Virtual::<Reducer<Fold>>::default();
    let mut dst = Virtual::<Reducer<Fold>>::default();
    assert_eq!(src.deliver(8, 1, 11), Outcome::Applied);
    assert_eq!(src.deliver(10, 1, 2), Outcome::Applied);
    let image = src.export_one(8).unwrap();
    assert!(!dst.install_one(8, &src.image()));
    assert!(!dst.install_one(10, &image));
    for n in 0..image.len() { assert!(!dst.install_one(8, &image[..n])); }
    assert!(dst.install_one(8, &image));
    assert_eq!(dst.deliver(8, 1, 11), Outcome::Duplicate);
    assert_eq!(dst.deliver(8, 1, 12), Outcome::Rejected);
    assert_eq!(dst.deliver(8, 2, 3), Outcome::Applied);
    assert!(!dst.install_one(8, &image));
    assert_eq!(dst.state(8).unwrap(), 25u64.to_be_bytes());
    assert_eq!(src.state(8).unwrap(), 11u64.to_be_bytes());
}
