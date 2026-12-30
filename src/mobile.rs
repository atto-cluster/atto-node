//! Per-key reducer for alternating, independently committed group moves.
//! Call freeze/install/deliver only from ordered Raft apply. Authenticate the
//! exporting group and bind snapshots to durable indices outside this reducer.
//! Never reinitialize a lost store or roll back only one group.
use crate::{Actor, Host, Outcome};
use std::marker::PhantomData;

pub struct Mobile<A> {
    id: u64,
    home: u16,
    side: u16,
    generation: u64,
    host: Host,
    actor: PhantomData<A>,
}

impl<A: Actor> Mobile<A> {
    /// Bootstrap once in both groups with identical id and home.
    pub fn new(id: u64, home: u16, side: u16) -> Option<Self> {
        let mut host = Host::default();
        if home > 1 || side > 1 || !host.bind::<A>(id) { return None; }
        Some(Self { id, home, side, generation: 1, host, actor: PhantomData })
    }

    pub fn generation(&self) -> u64 { self.generation }

    pub fn active(&self) -> bool {
        self.side == (self.home ^ ((self.generation - 1) & 1) as u16)
    }

    pub fn state(&self) -> Option<&[u8]> {
        if !self.active() { return None; }
        self.host.state(self.id)
    }

    pub fn deliver(&mut self, generation: u64, sequence: u64, value: u64) -> Outcome {
        if !self.active() || self.generation != generation { return Outcome::Rejected; }
        self.host.deliver(self.id, A::SCHEMA, sequence, value)
    }

    // A freeze is irreversible. On failure retry export, never unfreeze locally.
    pub fn freeze(&mut self, expected: u64) -> bool {
        if !self.active() || expected != self.generation || self.host.slots[&self.id].last == 0 {
            return false;
        }
        let Some(next) = expected.checked_add(1) else { return false };
        self.generation = next;
        true
    }

    pub fn export(&self) -> Option<Vec<u8>> {
        (!self.active() && self.generation > 1).then(|| self.image())
    }

    pub fn image(&self) -> Vec<u8> {
        let mut bytes = b"ATTOMOB1".to_vec();
        bytes.extend([self.home as u8, self.side as u8]);
        bytes.extend(self.generation.to_be_bytes());
        bytes.extend(self.host.image());
        bytes
    }

    /// Restore only an independently verified checkpoint for this exact slot.
    pub fn restore(id: u64, home: u16, side: u16, bytes: &[u8]) -> Option<Self> {
        let mut out = Self::new(id, home, side)?;
        if !bytes.starts_with(b"ATTOMOB1") || bytes.get(8..10)? != [home as u8, side as u8] {
            return None;
        }
        out.generation = u64::from_be_bytes(bytes.get(10..18)?.try_into().ok()?);
        if out.generation == 0 || !out.host.restore(&bytes[18..]) { return None; }
        let empty = out.host.slots[&id].last == 0;
        if empty && out.generation > 1 || !empty && out.generation == 1 && !out.active() {
            return None;
        }
        Some(out)
    }

    pub fn install(&mut self, authenticated_side: u16, bytes: &[u8]) -> bool {
        if self.active() || authenticated_side != (self.side ^ 1) { return false; }
        let Some(incoming) = Self::restore(self.id, self.home, authenticated_side, bytes)
            else { return false };
        if incoming.active() || self.generation.checked_add(1) != Some(incoming.generation) {
            return false;
        }
        let old = &self.host.slots[&self.id];
        let new = &incoming.host.slots[&self.id];
        if new.last < old.last || (new.last == old.last &&
            (new.message != old.message || new.state != old.state)) { return false; }
        self.host = incoming.host;
        self.generation = incoming.generation;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::guest::{Program, Reducer};
    use Outcome::*;
    struct Fold;
    impl Program for Fold {
        const SCHEMA: u64 = 701;
        const SOURCE: &'static str = include_str!("../guests/fold.atto");
    }
    type Key = Mobile<Reducer<Fold>>;

    #[test]
    fn round_trip_rejects_old_receipts_and_images_after_crash() {
        let mut a = Key::new(8, 0, 0).unwrap();
        let mut b = Key::new(8, 0, 1).unwrap();
        assert_eq!(a.deliver(1,1,11), Applied);
        assert!(!b.install(0, &a.image()));
        assert!(a.freeze(1));
        let first = a.export().unwrap();
        for i in 0..first.len() { assert!(!b.install(0, &first[..i])); }
        assert!(!b.install(1, &first));
        assert!(!Key::new(10,0,1).unwrap().install(0,&first));
        assert!(b.install(0,&first));
        assert_eq!(b.deliver(2,1,11), Duplicate);
        assert_eq!(b.deliver(2,2,3), Applied);
        assert!(b.freeze(2));
        let second = b.export().unwrap();
        a = Key::restore(8,0,0,&first).unwrap();
        assert!(a.install(1,&second));
        assert_eq!(a.deliver(1,3,99), Rejected);
        assert_eq!(a.deliver(3,2,3), Duplicate);
        assert_eq!(a.deliver(3,3,7), Applied);
        assert_eq!(a.state().unwrap(), 57u64.to_be_bytes());
        assert!(a.freeze(3));
        let third = a.export().unwrap();
        let before = b.image();
        assert!(!b.install(0,&first));
        assert_eq!(b.image(), before);
        assert!(b.install(0,&third));
        assert!(b.freeze(4));
        assert!(!a.install(1,&second));
        assert!(a.install(1,&b.export().unwrap()));
        assert_eq!(a.state().unwrap(), 57u64.to_be_bytes());
        a.generation = u64::MAX;
        assert!(!a.freeze(u64::MAX));
    }
}
